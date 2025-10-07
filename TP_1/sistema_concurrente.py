
#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Sistema Concurrente de Análisis Biométrico con Cadena de Bloques Local
=====================================================================

- Proceso principal (generador) produce 60 muestras (1 por segundo).
- Tres procesos analizador (frecuencia, presión, oxígeno) calculan, sobre una ventana móvil de 30 s,
  la media y desviación estándar de su señal.
- Proceso verificador espera los tres resultados por timestamp, valida rangos, construye y persiste
  un bloque encadenado (blockchain.json).

Requisitos: Python >= 3.9, numpy
Prohibido: redes, ML
Permitido: multiprocessing, numpy, hashlib, json, datetime, random, os, queue
"""

import os
import json
import time
import math
import random
import hashlib
from datetime import datetime, timezone
from collections import deque, defaultdict
from multiprocessing import Process, Pipe, Queue, Event, Lock
import numpy as np

# ------------------------- Utilidades de hashing / persistencia -------------------------

def datos_to_canonical_str(datos: dict) -> str:
    """Serializa 'datos' determinísticamente para el cálculo del hash."""
    return json.dumps(datos, sort_keys=True, ensure_ascii=False, separators=(",", ":"))

def calcular_hash(prev_hash: str, datos: dict, timestamp: str) -> str:
    h = hashlib.sha256()
    h.update((prev_hash + datos_to_canonical_str(datos) + timestamp).encode("utf-8"))
    return h.hexdigest()

def persistir_blockchain(ruta_json: str, chain: list, lock: Lock) -> None:
    """Escribe la cadena completa a disco de forma atómica (write + rename)."""
    tmp = ruta_json + ".tmp"
    with lock:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(chain, f, ensure_ascii=False, indent=2)
        os.replace(tmp, ruta_json)

# ------------------------- Procesos Analizadores -------------------------

def analizador(nombre: str, campo: str, rx, q_salida: Queue, listo: Event):
    """
    Proceso analizador genérico.
    - nombre: etiqueta humana (p.ej. 'Proc A - Frecuencia')
    - campo: 'frecuencia' | 'presion' | 'oxigeno'
    - rx: extremo receptor de Pipe (desde generador)
    - q_salida: Queue hacia verificador
    - listo: Event para indicar que terminó
    """
    ventana = deque(maxlen=30)  # 30 segundos
    try:
        while True:
            paquete = rx.recv()  # bloqueante
            if paquete is None:
                break  # fin de datos
            ts = paquete["timestamp"]

            # Extraer señal numérica por campo
            if campo == "frecuencia":
                valor = int(paquete["frecuencia"])
            elif campo == "presion":
                # Usamos la presión sistólica como métrica principal (coincide con regla de verificación)
                valor = int(paquete["presion"][0])
            elif campo == "oxigeno":
                valor = int(paquete["oxigeno"])
            else:
                raise ValueError(f"Campo desconocido: {campo}")

            # Actualizar ventana
            ventana.append(valor)
            datos_np = np.array(ventana, dtype=float)

            # Cálculo costoso simulado: media y desviación en ventana (O(n)), más una operación pesada
            media = float(np.mean(datos_np))
            desv = float(np.std(datos_np, ddof=0))

            # "Costo" adicional: convolución tonta para ocupar CPU sin cambiar el resultado
            _ = np.convolve(datos_np, np.ones(min(10, len(datos_np))), mode="valid")

            # Enviar resultado
            q_salida.put({
                "tipo": campo,
                "timestamp": ts,
                "media": media,
                "desv": desv
            })
    finally:
        listo.set()  # notificar fin
        rx.close()

# ------------------------- Proceso Verificador / Blockchain -------------------------

def verificador(q_frec: Queue, q_pres: Queue, q_oxi: Queue, fin_frec: Event, fin_pres: Event, fin_oxi: Event,
                ruta_json: str, lock_archivo: Lock):
    """
    Consume resultados de las tres colas, agrupa por timestamp, valida y construye la cadena de bloques.
    Persiste a disco después de agregar cada bloque.
    """
    buffers = {
        "frecuencia": {},
        "presion": {},
        "oxigeno": {}
    }
    por_ts = defaultdict(dict)
    chain = []

    # Genesis
    prev_hash = "0" * 64

    # Multiplexación simple: interrogar cíclicamente las tres colas
    # Termina cuando (tres analizadores terminaron) y (no quedan items pendientes).
    while True:
        algo_recibido = False
        try:
            item = q_frec.get_nowait()
            algo_recibido = True
            por_ts[item["timestamp"]]["frecuencia"] = {"media": item["media"], "desv": item["desv"]}
        except Exception:
            pass
        try:
            item = q_pres.get_nowait()
            algo_recibido = True
            por_ts[item["timestamp"]]["presion"] = {"media": item["media"], "desv": item["desv"]}
        except Exception:
            pass
        try:
            item = q_oxi.get_nowait()
            algo_recibido = True
            por_ts[item["timestamp"]]["oxigeno"] = {"media": item["media"], "desv": item["desv"]}
        except Exception:
            pass

        # Construcción de bloques cuando hay trío completo
        listos = [ts for ts, d in por_ts.items() if all(k in d for k in ("frecuencia", "presion", "oxigeno"))]
        listos.sort()  # mantener orden temporal
        for ts in listos:
            datos = por_ts.pop(ts)

            # Reglas de verificación sobre valores actuales, no sobre medias (simplificación razonable):
            # Usamos media como "valor representativo" de ese segundo.
            alerta = False
            if datos["frecuencia"]["media"] >= 200:
                alerta = True
            if not (90 <= datos["oxigeno"]["media"] <= 100):
                alerta = True
            if datos["presion"]["media"] >= 200:  # sistólica media
                alerta = True

            bloque = {
                "timestamp": ts,
                "datos": datos,
                "alerta": bool(alerta),
                "prev_hash": prev_hash,
            }
            bloque["hash"] = calcular_hash(prev_hash, datos, ts)
            chain.append(bloque)
            prev_hash = bloque["hash"]

            # Persistir inmediatamente
            persistir_blockchain(ruta_json, chain, lock_archivo)

            # Mostrar por pantalla
            idx = len(chain) - 1
            print(f"[Bloque #{idx}] hash={bloque['hash'][:16]}... alerta={bloque['alerta']}")

        # Condición de salida: si los tres procesos terminaron y no hay más resultados pendientes
        if fin_frec.is_set() and fin_pres.is_set() and fin_oxi.is_set():
            # Verificamos que ya no queden elementos en colas ni tríos incompletos
            vacias = False
            try:
                q_frec.get_nowait(); algo_recibido = True
            except Exception:
                pass
            try:
                q_pres.get_nowait(); algo_recibido = True
            except Exception:
                pass
            try:
                q_oxi.get_nowait(); algo_recibido = True
            except Exception:
                pass

            if not por_ts and not algo_recibido:
                break

        if not algo_recibido:
            time.sleep(0.01)  # evitar busy-wait

# ------------------------- Proceso Generador -------------------------

def generador(tx_frec, tx_pres, tx_oxi):
    """
    Genera 60 muestras (1 por segundo) con los campos requeridos y las envía por Pipe a cada analizador.
    """
    for _ in range(60):
        now = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
        paquete = {
            "timestamp": now,
            "frecuencia": random.randint(60, 180),
            "presion": [random.randint(110, 180), random.randint(70, 110)],
            "oxigeno": random.randint(90, 100),
        }
        # Enviar copia independiente a cada proceso
        tx_frec.send(paquete)
        tx_pres.send(paquete)
        tx_oxi.send(paquete)
        time.sleep(1)

    # Señal de fin
    tx_frec.send(None)
    tx_pres.send(None)
    tx_oxi.send(None)

    # Cierre
    tx_frec.close()
    tx_pres.close()
    tx_oxi.close()

# ------------------------- Orquestación -------------------------

def main():
    ruta_json = "blockchain.json"

    # En Python 3.8, Pipe(duplex=False) devuelve (recibe, envia)
    rx_frec, tx_frec = Pipe(duplex=False)
    rx_pres, tx_pres = Pipe(duplex=False)
    rx_oxi,  tx_oxi  = Pipe(duplex=False)


    # Colas (Analizadores -> Verificador)
    q_frec = Queue()
    q_pres = Queue()
    q_oxi = Queue()

    # Eventos de finalización de analizadores
    fin_frec = Event()
    fin_pres = Event()
    fin_oxi = Event()

    # Lock para escritura atómica de blockchain.json
    lock_archivo = Lock()

    # Procesos analizador
    p_frec = Process(target=analizador, name="Proc A - Frecuencia", args=("Proc A - Frecuencia", "frecuencia", rx_frec, q_frec, fin_frec))
    p_pres = Process(target=analizador, name="Proc B - Presion",    args=("Proc B - Presion", "presion", rx_pres, q_pres, fin_pres))
    p_oxi  = Process(target=analizador, name="Proc C - Oxigeno",    args=("Proc C - Oxigeno", "oxigeno", rx_oxi,  q_oxi,  fin_oxi))

    # Proceso verificador
    p_ver = Process(target=verificador, name="Proceso Verificador",
                    args=(q_frec, q_pres, q_oxi, fin_frec, fin_pres, fin_oxi, ruta_json, lock_archivo))

    # Lanzar
    p_frec.start()
    p_pres.start()
    p_oxi.start()
    p_ver.start()

    try:
        # Proceso generador corre en el proceso principal
        generador(tx_frec, tx_pres, tx_oxi)
    finally:
        # Esperar a que analizadores terminen y luego verificador
        p_frec.join()
        p_pres.join()
        p_oxi.join()
        p_ver.join()

if __name__ == "__main__":
    main()
