
#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
verificar_cadena.py
-------------------
- Relee blockchain.json
- Verifica encadenamiento y hashes
- Genera reporte.txt con métricas globales
"""

import json
import hashlib
from statistics import mean
from pathlib import Path

def datos_to_canonical_str(datos: dict) -> str:
    return json.dumps(datos, sort_keys=True, ensure_ascii=False, separators=(",", ":"))

def recomputar_hash(prev_hash: str, datos: dict, timestamp: str) -> str:
    h = hashlib.sha256()
    h.update((prev_hash + datos_to_canonical_str(datos) + timestamp).encode("utf-8"))
    return h.hexdigest()

def verificar_y_reportar(ruta_json="blockchain.json", ruta_reporte="reporte.txt"):
    p = Path(ruta_json)
    if not p.exists():
        raise FileNotFoundError(f"No se encontró {ruta_json}. Ejecute primero el sistema principal.")

    with open(p, "r", encoding="utf-8") as f:
        chain = json.load(f)

    corruptos = []
    prev_hash = "0" * 64

    # Acumuladores para promedio general (usamos las medias por bloque)
    frec_medias = []
    pres_medias = []
    oxi_medias  = []

    for idx, bloque in enumerate(chain):
        ts = bloque["timestamp"]
        datos = bloque["datos"]
        esperado = recomputar_hash(prev_hash, datos, ts)

        if esperado != bloque.get("hash", "") or prev_hash != bloque.get("prev_hash", ""):
            corruptos.append(idx)

        # Acumular medias
        frec_medias.append(datos["frecuencia"]["media"])
        pres_medias.append(datos["presion"]["media"])
        oxi_medias.append(datos["oxigeno"]["media"])

        prev_hash = bloque.get("hash", "")

    total_bloques = len(chain)
    bloques_alerta = sum(1 for b in chain if b.get("alerta", False))

    # Promedios globales
    prom_frec = mean(frec_medias) if frec_medias else 0.0
    prom_pres = mean(pres_medias) if pres_medias else 0.0
    prom_oxi  = mean(oxi_medias)  if oxi_medias  else 0.0

    # Escribir reporte
    with open(ruta_reporte, "w", encoding="utf-8") as f:
        f.write("REPORTE DE CADENA BIOMÉTRICA\n")
        f.write("============================\n\n")
        f.write(f"Total de bloques: {total_bloques}\n")
        f.write(f"Bloques con alerta: {bloques_alerta}\n")
        if corruptos:
            f.write(f"Bloques corruptos: {len(corruptos)} -> {corruptos}\n")
        else:
            f.write("Bloques corruptos: 0 -> (cadena íntegra)\n")
        f.write("\nPromedios globales (sobre 'media' por bloque):\n")
        f.write(f" - Frecuencia (lpm): {prom_frec:.2f}\n")
        f.write(f" - Presión sistólica (mmHg): {prom_pres:.2f}\n")
        f.write(f" - Oxígeno (%): {prom_oxi:.2f}\n")

    print("Verificación completa.")
    if corruptos:
        print(f"¡Atención! Se detectaron bloques corruptos en índices: {corruptos}")
    else:
        print("Cadena íntegra.")

    print(f"Reporte escrito en: {ruta_reporte}")

if __name__ == "__main__":
    verificar_y_reportar()
