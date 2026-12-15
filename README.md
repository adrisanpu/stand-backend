# Stand · Backend

API y lógica de plataforma para las experiencias de Stand: registro, partidas,
resultados, clientes y premios. Es una aplicación **AWS SAM** con funciones
Lambda en **Python 3.13**, separada del
[frontend](https://github.com/adrisanpu/stand-frontend) y la
[web comercial](https://github.com/adrisanpu/stand-website).

## Arquitectura

```mermaid
flowchart LR
    UI[Frontend · organizador y participante] --> API[API Gateway]
    API --> L[Funciones Lambda]
    L --> D[(DynamoDB)]
    L --> S[(S3 · recursos)]
    L --> E[Entrega e integraciones]
```

Las funciones comparten utilidades en `layers/stand_common/`. La plataforma
valida la sesión y guarda resultados y estados de premios; las escenas de los juegos desacoplados no reciben tokens
ni acceden directamente a la API.

## Desarrollo local

Necesitas Python 3.13 y AWS SAM CLI. Docker es necesario para `sam local`;
AWS CLI y credenciales configuradas solo son necesarios para operar en AWS.
Desde la raíz del backend:

```bash
# Activa primero un entorno virtual Python 3.13.
python -m pip install -r requirements-test.txt
python -m pytest tests/ -q

sam build
python scripts/check_common_layer.py .aws-sam/build/StandCommonLayer
```

Para invocar funciones localmente, usa un evento de prueba válido para la
función elegida. No guardes secretos ni credenciales en el repositorio. Los
tests locales no verifican servicios externos ni despliegan recursos.

| Ruta | Contenido |
|---|---|
| `template.yaml` | Infraestructura, rutas, funciones y permisos |
| `src/` | Implementación de las Lambda |
| `layers/stand_common/python/` | Utilidades y dependencias compartidas |
| `tests/` | Pruebas automatizadas |
| `scripts/` | Comprobaciones y migraciones explícitas |

## Contratos y despliegue

- La configuración específica de un juego se almacena en `type.<GAME_TYPE>`;
  reutiliza los helpers de `stand_common` y los contratos existentes.
- El registro web verifica el correo. Los demás campos dependen de la
  configuración del evento y de las integraciones activas.
- **RULETA sustituye a RULET4** en el código actual. La migración de datos
  requiere coordinación y copia de seguridad; no se ejecuta automáticamente.
- El cierre de un evento y la entrega de premios pueden ser asíncronos. Un
  premio asignado, un correo aceptado y un premio recogido son estados distintos.

`dev` y producción usan recursos separados; comprueba siempre la versión
desplegada antes de integrar cambios de frontend. El workflow de backend prueba
las PR hacia `dev` y `main`, y despliega dev al recibir un push a `dev`.
**Un despliegue, migración o cambio en datos reales requiere autorización.**

## Guías

- [Entorno de desarrollo y despliegue](docs/DEV_ENVIRONMENT.md)
- [Flujo de trabajo y ramas](docs/DEVELOPMENT_WORKFLOW.md)
- [Configuración del correo](docs/EMAIL_SETUP.md)
- [Integración con Instagram](docs/INSTAGRAM_INTEGRATION.md)
- [Integración Kivly](docs/KIVLY_INTEGRATION.md)
- [BASKET](docs/BASKET.md)
- [Referencia histórica de contratos y migraciones](PROJECT_REFERENCE.md):
  conserva información detallada anterior, que puede estar desactualizada.

Trabaja en ramas de tarea, revisa los cambios y abre una PR. Coordina cambios
de contrato con el frontend y no incluyas credenciales ni datos de participantes.
