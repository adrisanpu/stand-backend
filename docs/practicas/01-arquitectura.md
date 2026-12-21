# 01 · Cómo viaja una petición

[Índice](../README.md) · Siguiente: [02 · Datos](02-datos.md)

**Objetivo.** Explicar cómo se pasa de pulsar «Guardar» a modificar un evento.
AWS SAM describe las piezas en un archivo. API Gateway elige una función
Lambda (código que se ejecuta al recibir una petición o un evento). Su
*handler* es el punto de entrada; el router elige la operación. Una capa
compartida distribuye código Python, no es otro servidor al que llamar.

```mermaid
flowchart LR
    O[Organizador] -->|JWT de Cognito| A[GameApi]
    P[Móvil] -->|Público o sesión| A
    A --> H[Lambda del dominio]
    X[Stripe y Meta] --> W[WebhooksApi] --> V[Lambda del proveedor]
    H --> D[(DynamoDB)]
    V --> D
    H --> S[(S3)]
    H -->|Código de acceso| M[Correo SES]
    H -.->|Trabajo diferido| B[Workers]
    T[Programación] --> B
    B <--> D
    B --> E[Kivly, Meta y SES]
```

**Práctica sin AWS.** Sigue una edición del evento ficticio `ABC123`:

1. En [GameApi](../../template.yaml) busca `/v2/events/{eventId}/configuration`.
   `GET` lee la configuración y `PATCH` la modifica. El token de Cognito
   identifica al organizador; el backend comprueba que el evento le pertenece.
2. En [operator_api](../../src/operator_api/lambda_function.py) sigue la ruta
   hasta [event_update](../../src/operator_api/operator_api/event_update.py).
   El identificador de la URL se usa como `gameId` en DynamoDB.
3. Dos pestañas leen la revisión 7. Si la primera guarda, la segunda ya no
   puede sobrescribirla con `If-Match: 7`. Debe volver a leer y comparar.

**Resultado esperado:** sabes distinguir quién acepta la petición, quién
decide si es válida y dónde se impide perder una actualización. Consulta el
[contrato del organizador](../api/organizador.md) para construir el cuerpo.

## Mapa de funciones

La [plantilla SAM](../../template.yaml) define 13 funciones. Cada directorio de
`src` es un paquete de despliegue; `layers/stand_common/python/stand_common`
contiene el runtime y los módulos compartidos. La asignación, validación,
puntuación y moderación ya no requieren llamadas síncronas entre Lambda.

| Función | Responsabilidad |
|---|---|
| `operator_api` | Eventos, configuración, participantes, moderación, CRM, catálogos e integraciones del propietario. |
| `participant_api` | Acceso público, inscripción, sesión, juego móvil, resultados, premios y wallet. |
| `forms_api` | Configuración, consultas y exportación de cuestionarios del organizador. |
| `draws_api` | Selección, persistencia de ganadores y programación de premios. |
| `account_api` | Cuenta y perfil. |
| `media_api` | Medios del organizador y URLs firmadas. |
| `billing_checkout` | Creación de sesiones de pago, sin conceder el plan. |
| `stripe_webhook` | Firma, deduplicación y confirmación del pago. |
| `instagram_webhook` | Desafío y firma de Meta, asociación de mensajes y solicitudes de premio. |
| `cors` | Preflight sin autenticación. |
| `kivly_registration_worker` | Resolución de identidad y recuperación de registros pendientes. |
| `reward_worker` | Cierre, adjudicación, entrega y notificaciones. |
| `catalog_maintenance` | Limpieza diaria de imágenes EMPAREJA2 sin referencia, con bloqueo y ventana de siete días. |

## Qué separa una operación de otra

- **Organizador:** Cognito y comprobación de propietario. `GET /v2/events` y
  `GET /v2/events/{id}/participants` devuelven `items` y `nextCursor`. Usar
  `limit` de 1 a 100 y repetir los filtros con cada `cursor`. Una página filtrada
  puede estar vacía y tener continuación. El cursor se firma para el recurso,
  usuario y filtros; la lista en vivo no es una instantánea.
- **Configuración:** `GET /v2/events/{id}/configuration` devuelve `configRevision`.
  Enviar ese valor en `If-Match` al hacer `PATCH` sobre la misma ruta. Se valida
  el conjunto y se realiza una sola escritura condicional. Sin revisión: 428;
  en conflicto: 412, recargar antes de editar. Home, formularios, catálogos y
  entregas son comandos separados: no hay transacción global con S3 o proveedores.
- **Miniaturas del operador:** el listado y la configuración incluyen
  `thumbnail.revision` y una `thumbnail.url` firmada durante una hora si hay
  imagen vigente. La revisión identifica la versión de representación,
  configuración del juego, formulario y premios, no las URL temporales.
  El navegador captura una vista móvil local y envía `{revision}` a
  `POST /v2/events/{id}/thumbnail`. Usar `url` y `fields` de la respuesta en
  un formulario S3 con `file` al final (PNG de 390 × 720, máximo 5 MiB, cinco
  minutos para subir). Confirmar mediante `PUT` en la misma ruta con
  `{revision, uploadId}`. El servidor valida el PNG y guarda una copia privada
  mediante actualización condicional del evento. Un 409 obliga a recargar la
  configuración. El guardado del evento nunca depende de la captura.
  Solo el propietario puede publicar; los eventos archivados conservan la última
  imagen sin permitir subidas. Se reutilizan los permisos y prefijos de medios
  de la partida, la expiración de cargas temporales etiquetadas y la limpieza
  al borrar. Sin migración de eventos: desplegar primero el backend y luego el
  frontend. Los clientes anteriores ignoran los campos nuevos.
- **Sorteos:** `POST /v2/events/{id}/raffle` requiere `Idempotency-Key`. Reutilizar
  clave y cuerpo para el mismo intento. Se guarda su huella y respuesta por
  propietario, evento y operación. Cambiar el cuerpo genera conflicto. Si el
  proceso se interrumpe antes de guardar la respuesta, conciliar ganadores y
  trabajos antes de desbloquear la clave; una clave nueva sería otro sorteo.
- **Participante:** `GET /v2/public/events/{id}`, `POST .../email/request` y
  `POST .../sessions` ofrecen información pública, verificación y acceso.
  Enviar `Authorization: Bearer <playerToken>` para `.../me` y sus subrutas,
  nunca la sesión en cuerpo o URL. El evento de la ruta prevalece; se rechazan
  identificadores contradictorios. Canje y wallet requieren el token del premio.
  El overlay gestiona la sesión; las escenas no reciben credenciales.
- **Juego:** `POST .../me/play/{action}` para acciones móviles; `POST .../me/attempts`
  y `POST .../me/attempts/{attemptId}/finish` para intentos. Conservar `attemptId`,
  evidencia y configuración inicial al reintentar. La moderación usa
  `POST /v2/events/{id}/play/{action}` con identidad de organizador.
- **Errores de los routers de juego:** `ok:false`, `code`, `message`, `requestId`
  y campos permitidos para recuperación. Los webhooks siguen en `/webhook/stripe`
  y `/webhook/instagram`; la firma se valida sobre el cuerpo original.

## Límites y observación

El [contador de plazas](02-datos.md) es exacto y no se fragmenta: muchas altas
simultáneas pueden competir por la misma fila. La [clasificación al cierre](04-premios.md)
se ordena en memoria por evento. Las páginas se pueden reanudar y solo se
publican tras comprobar el ciclo y la revisión. El cliente no necesita
recorrer todos los premios: se consultan por prefijo del jugador y por lotes.

API Gateway mide tráfico y latencia por ruta; DynamoDB, capacidad y throttling.
Los logs de petición registran ruta, `requestId`, duración, estado y conflicto.
Las alarmas `WorkerErrors` y `RegistrationWorkerErrors` cubren errores Lambda.
En CloudWatch, espacio `Stand`, dimensiones `Stage` y `Worker`, revisar
`PendingAge` (segundos, máximo observado por barrido), `ReconciliationRequired`
y `ResolutionFailed` de registro. Un error de negocio gestionado no implica
un error Lambda. No inferir costes o capacidad reales de las pruebas locales.

Para cambiar de versión, seguir la [guía de migración y reversión](../operacion/MIGRATION_V2.md).
