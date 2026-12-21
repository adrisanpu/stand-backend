# Stand · Backend

API y lógica de plataforma para las experiencias de Stand: registro, partidas,
resultados, clientes y premios. Es una aplicación **AWS SAM** con funciones
Lambda en **Python 3.13**, separada del
[frontend](https://github.com/adrisanpu/stand-frontend) y la
[web comercial](https://github.com/adrisanpu/stand-website).

**[Documentación del backend](docs/README.md)** · [Prácticas de arquitectura y datos](docs/practicas/01-arquitectura.md) · [Referencia de API](docs/api/README.md) · [Guías para modelos](docs/modelos/README.md)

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

El [mapa de las 13 Lambda](docs/practicas/01-arquitectura.md) detalla los módulos de
administración y móvil, el registro de juegos y la recuperación de trabajos.
Para sustituir v1, seguir la [guía de migración y reversión](docs/operacion/MIGRATION_V2.md)
antes de publicar backend o frontend.

### CROSS · API v2

`settings.cross` permite cambiar `character` y `scenario` por separado
(por defecto `sudorin` y `barcelona`, `configVersion: "1"`).
`GET /v2/events/{id}/configuration` devuelve los tres campos en `configuration`;
la lectura pública los expone en `crossConfig` y `type.CROSS`.

Como DRIVE, usa `POST /v2/public/events/{id}/me/attempts` y
`POST /v2/public/events/{id}/me/attempts/{attemptId}/finish` con Bearer. Reutilizar
`attemptId` en reintentos. El inicio fija `configSnapshot`, recuperable en
`assignment.attempt.configSnapshot`. El final acepta `distance` en metros
enteros (0–1 000 000) y `reason`: `collision`, `lag` o `interrupted`.
No hay simulación en servidor: tras una interrupción se reconcilia al volver,
sin abrir otro intento ni saltarse el cierre del evento.

Los premios usan las reglas comunes. En `rewardSummary.awards` o `nativePrizes`
solo cuentan como victoria los IDs de Stand `available`/`delivered` o de
Kivly `confirmed`. La cola, los errores y la conexión pendiente no confirman
entrega. Deduplicar por ID de adjudicación, no por `prizeOutcome`.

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
| `scripts/` | Comprobaciones y utilidades operativas |

## Contratos y despliegue

- La configuración específica de un juego se almacena en `type.<GAME_TYPE>`;
  reutiliza los helpers de `stand_common` y los contratos existentes.
- El registro web verifica el correo. Los demás campos dependen de la
  configuración del evento y de las integraciones activas.
- **RULETA sustituye a RULET4** en el código actual. Los datos antiguos pueden
  requerir una migración coordinada y copia de seguridad; no hay una herramienta
  de migración puntual incluida ni se ejecuta automáticamente.
- El cierre de un evento y la entrega de premios pueden ser asíncronos. Un
  premio asignado, un correo aceptado y un premio recogido son estados distintos.

`dev` y producción usan recursos separados; comprueba siempre la versión
desplegada antes de integrar cambios de frontend. El workflow de backend prueba
las PR hacia `dev` y `main`, y solo despliega un push a `dev` si la variable
de Actions `STAND_V2_READY` vale `true`.
**Un despliegue, migración o cambio en datos reales requiere autorización.**

## Guías

- [Entorno de desarrollo y despliegue](docs/operacion/DEV_ENVIRONMENT.md)
- [Flujo de trabajo y ramas](docs/operacion/DEVELOPMENT_WORKFLOW.md)
- [Configuración del correo](docs/integraciones/EMAIL_SETUP.md)
- [Integración con Instagram](docs/integraciones/INSTAGRAM_INTEGRATION.md)
- [Integración Kivly](docs/integraciones/KIVLY_INTEGRATION.md)
- [BASKET](docs/practicas/BASKET.md)
- [Referencia histórica de contratos y migraciones](PROJECT_REFERENCE.md):
  conserva información detallada anterior, que puede estar desactualizada.

Trabaja en ramas de tarea, revisa los cambios y abre una PR. Coordina cambios
de contrato con el frontend y no incluyas credenciales ni datos de participantes.
