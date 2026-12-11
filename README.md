
<img width="1366" height="768" alt="image" src="https://github.com/user-attachments/assets/7d71bac5-6a02-441e-a53a-86aa4165beee" />
# Extracción de Bases de Datos SQL

Herramienta de crawler en Python 3 orientada a auditorías autorizadas: rastrea un sitio,
detecta archivos de bases de datos expuestos (`.sql`, `.xls`, `.xlsx`, `.zip`, `.bak`, `.tar`, `.gz`)
y los descarga de forma controlada.

> ⚠️ Úsala únicamente sobre sistemas donde tengas **permiso explícito** de prueba.

## Características

- Rastreo concurrente de enlaces con límite por dominio (rate limiting)
- Respeto de `robots.txt` antes de descargar
- Detección de archivos con extensiones de base de datos / backup
- Verificación de `Content-Type` y forzado de extensión apropiada
- Límite de tamaño de descarga (por defecto 200 MB)
- Persistencia de estado (`crawler_state.json`) para reanudar el rastreo
- Logging en consola y en `crawler.log`

## Requisitos

```bash
pip install requests beautifulsoup4
