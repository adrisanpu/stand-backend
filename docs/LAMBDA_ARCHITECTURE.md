# Stand v2: funciones por dominio

La [plantilla SAM](../template.yaml) define 13 funciones. Cada directorio de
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

## Límites de la API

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

## Añadir un juego

1. Crear `games/<juego>/plugin.py` y solo los módulos de mecánica necesarios.
   Declarar un `Game` de `game_runtime/contracts.py` con versión, comandos
   permitidos por identidad, evidencia y funciones de configuración, asignación,
   validación, puntuación, moderación o proyección que correspondan.
2. Registrarlo una vez en `game_runtime/registry.py`. `game_access.py` deriva
   las familias. No añadir una Lambda, tabla o ruta para reutilizar una capacidad.
   Un comando nuevo sí requiere definir su contrato y autorización.
3. Añadir el adaptador frontend, recursos y pruebas de ambos contratos. Verificar
   reanudación, repetición, aislamiento entre jugadores y límites de cierre.

EMPAREJA2 y LETRAS tienen validadores propios; la interacción móvil de LETRAS
no expone el validador del organizador. STACK y BASKET comprueban evidencias
distintas. DRIVE y CROSS comparten `game_runtime/distance.py`. T1MER mantiene
su criterio de puntuación, RULETA su giro e IMPOSTOR sus rondas y vistas
privadas de rol y palabra. Un tipo o acción no registrado se rechaza.

## Datos y consistencia

- `events-v2` contiene metadatos y configuración. `runtime-v2` separa
  contadores, último ID, códigos y registros de idempotencia. La reserva de
  plaza, el código, la identidad y el participante se confirman juntos. El
  contador exacto puede ser un punto de contención; no se fragmenta.
- `players-v2` conserva la partida y actualiza el GSI `leaderboard` junto con
  el resultado. El top en vivo es **provisional**: una escritura reciente puede
  faltar y la posición propia fuera del top puede ser `null`. T1MER ordena por
  puntuación ascendente e ID; los intentos, por puntuación descendente, hora de
  finalización e ID. `top_finish` utiliza una lectura consistente al terminar,
  nunca el GSI. No se recalcula esa adjudicación con el ranking final.
- `POST /v2/events/{id}/close` devuelve **202** con `operationId`. Consultar
  `GET /v2/events/{id}/operations/{operationId}`: `pending`, `failed` (consultar
  `retryScheduled`) o `completed`. Se bloquean nuevas altas e intentos, se espera
  la ventana admitida y se lee la fuente consistente. `leaderboards-v2` publica
  el resultado por ciclo tras escribir páginas y posiciones con condiciones de
  ciclo y revisión. Se pueden reanudar páginas; la clasificación aún se ordena en
  memoria por evento. `completed` no confirma una entrega externa.
- `awards-v2` conserva unidades, asignaciones y referencias por participante.
  Los premios propios se buscan por prefijo y lectura por lotes. `reward-tasks-v2`
  guarda el cálculo y las tareas; las entregas pendientes permanecen asociadas
  a la unidad. `registrations-v2` mantiene la resolución de identidad de Kivly.
  Se intenta la invocación asíncrona tras confirmar la escritura. La recuperación
  consulta `pending-work`, relee la fila consistente y comprueba el bloqueo temporal
  antes de actuar. Una entrega incierta requiere conciliación, no reenvío.

API Gateway mide tráfico y latencia por ruta; DynamoDB, capacidad y throttling.
Los logs de petición registran ruta, `requestId`, duración, estado y conflicto.
Las alarmas `WorkerErrors` y `RegistrationWorkerErrors` cubren errores Lambda.
En CloudWatch, espacio `Stand`, dimensiones `Stage` y `Worker`, revisar
`PendingAge` (segundos, máximo observado por barrido), `ReconciliationRequired`
y `ResolutionFailed` de registro. Un error de negocio gestionado no implica
un error Lambda. No inferir costes o capacidad reales de las pruebas locales.

Para cambiar de versión, seguir la [guía de migración y reversión](MIGRATION_V2.md).
