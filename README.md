
# Sistema Concurrente de Análisis Biométrico con Cadena de Bloques Local

## Requisitos
- Python 3.9 o superior
- `numpy`

## Estructura
- `sistema_concurrente.py`: ejecuta el generador, analizadores y verificador; persiste `blockchain.json`.
- `verificar_cadena.py`: verifica la integridad de la cadena y genera `reporte.txt`.

## Ejecución

1. Crear entorno y dependencias (opcional):
   ```bash
   python -m venv .venv && source .venv/bin/activate
   pip install numpy
   ```

2. Ejecutar el sistema principal (duración ~60 s):
   ```bash
   python sistema_concurrente.py
   ```
   Se irán mostrando los bloques creados. Al finalizar, tendrá `blockchain.json` en el directorio actual.

3. Verificar cadena y generar reporte:
   ```bash
   python verificar_cadena.py
   ```
   Esto recalcula los hashes, reporta posibles corrupciones y escribe `reporte.txt` con métricas globales.

## Notas de Diseño

- IPC:
  - **Principal → Analizadores**: un `multiprocessing.Pipe` *unidireccional* por analizador (tres Pipes).
  - **Analizadores → Verificador**: una `multiprocessing.Queue` por analizador.
- Sincronización:
  - Cada analizador expone un `Event` de finalización que el verificador observa para cerrar limpiamente.
  - Escritura de `blockchain.json` protegida con `Lock` y patrón *write-then-rename* para atomicidad.
- Cálculo "costoso":
  - Media y desviación sobre ventana móvil de 30 s con `numpy`, más una convolución dummy para ocupar CPU.
- Verificación simple:
  - Regla de alerta si: `frecuencia >= 200`, `oxigeno` fuera de `[90, 100]`, o `presion sistólica >= 200` (usamos la media como valor representativo por segundo).
- Hash:
  - `sha256(prev_hash + json_datos_canonical + timestamp)` con `json.dumps(sort_keys=True)` para determinismo.
- Terminación limpia:
  - El generador envía `None` como *sentinel* por Pipe a cada analizador. Los analizadores setean su `Event` al finalizar; el verificador sale cuando los tres terminaron y no quedan resultados pendientes.

## Prácticas de Estilo
- Código con comentarios, PEP8 razonable, manejo de errores básico y sin bucles ocupados.
