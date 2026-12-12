# 🗃️ Extracción de Bases de Datos SQL

Rastreador web (*crawler*) en **Python 3**, pensado para auditorías **autorizadas**: recorre un sitio siguiendo sus enlaces, detecta archivos de bases de datos o respaldos expuestos (`.sql`, `.xls`, `.xlsx`, `.zip`, `.bak`, `.tar`, `.gz`) y los descarga de forma controlada para su revisión.

Es un único script (`sql.py`) que usa las librerías **requests** y **BeautifulSoup**, y se ejecuta desde la línea de comandos.

> ⚠️ **Úsalo únicamente sobre sistemas donde tengas permiso explícito de prueba.** Rastrear y descargar archivos de sitios ajenos sin autorización puede ser ilegal.

---

## 📸 Captura de pantalla

<p align="center">
  <img src="https://github.com/user-attachments/assets/7d71bac5-6a02-441e-a53a-86aa4165beee" width="850" alt="Extracción de Bases de Datos SQL en ejecución">
</p>

Es una herramienta de **consola**, sin interfaz gráfica. Mientras rastrea, va imprimiendo una línea por cada página que visita y, al final, una línea por cada archivo que logra descargar, por ejemplo:

```
2026-12-12 10:30:01 [INFO] Iniciando crawl en https://ejemplo.com
2026-12-12 10:30:02 [INFO] [visitando] https://ejemplo.com
2026-12-12 10:30:04 [INFO] [visitando] https://ejemplo.com/descargas
2026-12-12 10:30:07 [INFO] [descargado] descargas_permitidas/backup.sql (184320 bytes)
```

Ese mismo registro se guarda también en el archivo `crawler.log`.

---

## ✨ Características

- 🕸️ **Rastreo de enlaces**: sigue los `<a href>` de cada página que visita, partiendo de una URL inicial.
- 📎 **Detección de archivos** cuya extensión sea `.sql`, `.xls`, `.xlsx`, `.zip`, `.bak`, `.tar` o `.gz`.
- 🤖 **Respeta `robots.txt`** antes de descargar cada archivo encontrado.
- 🔍 **Verifica el `Content-Type`** de la descarga y corrige la extensión del archivo si no coincide con una de las permitidas.
- 📏 **Límite de tamaño por descarga** (200 MB de forma predeterminada; se cancela y borra el archivo si lo supera).
- 💾 **Guarda su progreso** en `crawler_state.json`, así que si lo interrumpes puede **reanudar** el rastreo donde se quedó.
- 📝 **Registro (log)** en la consola y en el archivo `crawler.log`.
- ⏱️ **Limita la velocidad de peticiones** por dominio (1 segundo entre peticiones, de forma predeterminada) para no saturar el sitio.
- 🪪 Se identifica con un **User-Agent propio** (`MiCrawlerLegal/3.0`) en lugar de hacerse pasar por un navegador.

---

## 🧰 Tecnologías

| Tecnología | Uso |
|------------|-----|
| Python 3 | Lenguaje principal |
| [requests](https://pypi.org/project/requests/) | Peticiones HTTP y descarga de archivos |
| [BeautifulSoup4](https://pypi.org/project/beautifulsoup4/) | Extracción de enlaces del HTML |
| `urllib.robotparser` | Lectura y respeto de `robots.txt` |
| `argparse` | Opciones de la línea de comandos |
| `logging` | Registro en consola y archivo |

---

## 📁 Estructura del proyecto

```
Extraccion-de-bases-de-datos-SQL/
├── README.md
└── sql.py                      # Todo el crawler: rastreo, descarga, estado y CLI
```

Al ejecutarlo, el script crea dos elementos adicionales en la misma carpeta:

```
├── crawler_state.json          # Progreso del rastreo (se puede borrar para empezar de cero)
├── crawler.log                 # Historial de la ejecución
└── descargas_permitidas/       # Carpeta donde se guardan los archivos descargados
```

---

## ▶️ Instalación

### Requisitos

- [Python 3.8](https://www.python.org/downloads/) o superior.

### Pasos

1. Clona el repositorio:
   ```bash
   git clone https://github.com/Aldair-Desarrollador-de-Software/Extraccion-de-bases-de-datos-SQL.git
   cd Extraccion-de-bases-de-datos-SQL
   ```
2. Instala las dependencias:
   ```bash
   pip install requests beautifulsoup4
   ```

---

## 🖥️ Uso

### Modo interactivo

```bash
python sql.py
```

El programa te pedirá la URL inicial:

```
Introduce la URL inicial (solo sitios donde tengas permiso): https://mi-sitio-autorizado.com
```

### Modo con argumentos

```bash
python sql.py --url https://mi-sitio-autorizado.com
```

### Opciones disponibles

| Opción | Abreviatura | Valor por defecto | Qué hace |
|--------|:-----------:|:------------------:|----------|
| `--url` | `-u` | *(pide la URL si falta)* | URL inicial del rastreo. Debe incluir `http://` o `https://`. |
| `--workers` | `-w` | `8` | Número de hilos reservados para el rastreo. |
| `--dw` | — | `6` | Número de hilos reservados para las descargas. |
| `--depth` | `-d` | `-1` (ilimitado) | Profundidad máxima de rastreo. |
| `--rate` | — | `1.0` | Segundos mínimos de espera entre peticiones al mismo dominio. |
| `--max-size-mb` | — | `200` | Tamaño máximo, en MB, de cada archivo a descargar. |

Ejemplo con opciones personalizadas:

```bash
python sql.py --url https://mi-sitio-autorizado.com --rate 2 --max-size-mb 50
```

### Reanudar un rastreo

Si interrumpes el programa (`Ctrl+C`) y vuelves a ejecutarlo con la misma URL, continuará desde donde se quedó gracias a `crawler_state.json`. Para empezar un rastreo **desde cero**, borra ese archivo antes de volver a ejecutar el script.

---

## ⚠️ Limitaciones conocidas

Para que el README refleje lo que el script hace realmente, y no solo lo que su diseño sugiere:

- 🐢 **El rastreo no es concurrente todavía.** Aunque existen las opciones `--workers` y `--dw` y el script importa `ThreadPoolExecutor`, la función que recorre las páginas (`crawl`) lo hace **una URL a la vez**; esas opciones no se usan todavía dentro del rastreo ni de las descargas.
- 🤖 **`robots.txt` solo se respeta al descargar un archivo**, no al seguir enlaces y visitar páginas durante el rastreo.
- 🛠️ El propio código documenta funciones que **no están implementadas**: una lista de rutas comunes de respaldo (`COMMON_PATHS`, como `backup.sql` o `db.zip`) y de parámetros típicos de descarga (`COMMON_PARAMS`, como `?file=` o `?download=`) están definidas pero **ningún punto del script las usa**. Tampoco hay detección de páginas de tipo "Index of /" (listados de directorio).
- 💾 El estado se reescribe en disco **después de procesar cada página**, lo que en sitios grandes puede volverse lento.
- 🔁 El rastreo no evita volver a visitar una URL ya en la cola (`to_visit`), así que una misma página puede agregarse más de una vez antes de marcarse como visitada.

---

## 🚀 Ideas para mejorar

- Implementar el rastreo **concurrente real** con `ThreadPoolExecutor`, aprovechando `--workers` y `--dw`.
- Aplicar la verificación de `robots.txt` también al **seguir enlaces**, no solo al descargar.
- Usar las listas `COMMON_PATHS` y `COMMON_PARAMS` ya definidas para probar rutas y parámetros comunes de descarga.
- Detectar listados de directorio ("Index of /") y extraer sus archivos.
- Limitar el rastreo a un único dominio (hoy puede seguir enlaces externos si no se le indica lo contrario).
- Generar un reporte final (TXT o JSON) con el resumen de páginas visitadas y archivos descargados.
- Añadir pruebas automatizadas para las funciones de utilidad (`normalizar_url`, `content_type_to_ext`, etc.).

---

## 📄 Licencia

Proyecto con fines educativos y de aprendizaje en seguridad informática. Agrega aquí la licencia de tu preferencia (por ejemplo, MIT) y conserva el aviso de uso autorizado.
