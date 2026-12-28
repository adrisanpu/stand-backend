[Índice de API](README.md)

# Servicios de cuenta, medios, eventos e integraciones

Las 15 operaciones se agrupan por tarea. La [plantilla SAM](../../template.yaml) declara dos API con etapa `prod`: usa la base de **GameApi** para las rutas `/v2` y el preflight, y la de **WebhooksApi** para `/webhook`. Las rutas de abajo no incluyen la etapa ni la consulta.

- **GameApi:** en las operaciones `/v2` de esta guía envía `Authorization: Bearer <JWT de Cognito>`. El servidor obtiene la identidad de `sub`, no del cuerpo. El autorizador puede rechazar la petición antes de llegar a Lambda.
- **Formato:** envía un objeto JSON cuando se indique cuerpo. En `/v2`, la [capa HTTP](../../layers/stand_common/python/stand_common/http_api.py) añade `ok: false`, `code`, `message` y `requestId` a los errores de Lambda. Si el error original es una frase, `code` puede ser `RequestFailed`. Un fallo inesperado puede dar **500** `InternalError`. Los webhooks no usan este formato común.
- **Práctica:** usa el evento ficticio `AULA01` y una cuenta de ensayo. Los ejemplos omiten credenciales, firmas y enlaces temporales. No publiques exportaciones de participantes ni respuestas de subida.

## Cuenta y perfil

Las tres operaciones actúan sobre la cuenta autenticada. Devuelven **200** con `user`: `userId`, `plan`, `activeUntil` (fecha o `null`), `profilePicUrl` (URL firmada por 3600 s o `null`) y, según el registro, `email`, `name`, `profilePhotoKey`, fechas y otros atributos. Se excluye `kivlyConnection`. En las tres, **401** si falta `sub` y **500** si falta la tabla o falla el acceso.

### `POST /v2/user` — Inicializar la cuenta

Sin cuerpo. Si no existe el registro, lo crea con plan `FREE`, fechas y correo de las declaraciones del JWT (`email` o `cognito:username`). Si existe, devuelve la cuenta sin recrearla. Corrige un plan `EVENT_24H` caducado a `FREE` y borra su vencimiento. Una creación concurrente se resuelve releyendo la cuenta, no con un 409.

### `GET /v2/user/me` — Consultar la cuenta

Sin parámetros. También corrige el plan caducado. **Diferencia con el alta:** si no hay registro, devuelve un perfil `FREE` sin guardarlo; no responde 404. Ejemplo parcial: `{"user":{"plan":"FREE","activeUntil":null,"profilePicUrl":null}}`.

### `PUT /v2/user/me` — Guardar nombre y foto

El cuerpo debe contener **exactamente** `name` (1–100 caracteres tras recortar espacios) y `profilePhotoKey`. Usa `null` para quitar la foto, por ejemplo `{"name":"Equipo azul","profilePhotoKey":null}`. Para asociarla, usa la `key` de una foto ya subida, bajo `users/{sub}/profile-photos/`, con nombre generado y extensión `.png`, `.jpg` o `.webp`.

Devuelve `user` actualizado y conserva el plan existente. **400** por campos incorrectos, clave ajena o inválida, foto no encontrada, tipo no admitido o tamaño fuera de 1 byte–5 MiB. **500** si falta el depósito de fotos al asociar una o falla el guardado.

Fuentes: [cuenta](../../src/account_api/lambda_function.py) · [pruebas de perfil](../../tests/test_account_profile.py).

## Biblioteca multimedia y apariencia

Cada operación utiliza el `sub` autenticado. Errores comunes: **401** sin `sub`; **500** por tabla no configurada o fallo de procesamiento (`UnhandledError`). Consultar o modificar la biblioteca puede crear una cuenta `FREE` si no existe.

### `GET /v2/user/media` — Consultar la biblioteca

Sin cuerpo. **200** con `ok`, `appearance` (puede ser `null`), `logo` (`items`, `selectedId`, `selected`, `defaults.dark` y `defaults.light`) y `home-background.items`. Cada recurso incluye metadatos y una `url` de lectura por 3600 s, que puede ser `null` si no se consigue firmar. Sin selección, `selected` es `null`; los logos predeterminados siguen disponibles. La foto de perfil se consulta en la cuenta.

### `POST /v2/user/media` — Preparar la subida o registrar archivos

La consulta distingue varios usos de **la misma ruta**:

1. **Con `?action=upload-url`**, envía `files` (1–10 objetos). Cada uno requiere `kind`, `contentType` y `sizeBytes` (entero positivo); `fileName` y `name` son opcionales.

   | `kind` | Tipos MIME | Máximo por archivo |
   | --- | --- | --- |
   | `profile-photo` | `image/png`, `image/jpeg`, `image/webp` | 5 MiB |
   | `logo` | Los anteriores y `image/svg+xml` | 5 MiB |
   | `home-background` | Imágenes de logo o `video/mp4`, `video/webm` | 5 MiB por imagen, 100 MiB por vídeo |

   Ejemplo: `{"files":[{"kind":"logo","fileName":"aula.png","contentType":"image/png","sizeBytes":2048}]}`.
   **200** con `ok` y `uploadUrls[]`: `kind`, `key`, `url`, `fields`, `expiresIn` (3600 s); logos y fondos incluyen también `id` y `meta`.
   **400** por lista, tipo o tamaño no válido; **500** por depósito no configurado o fallo de firma (`PresignFailed` para logos y fondos).
2. **Sube el archivo a S3**, no a esta API: envía a `url` un formulario `multipart/form-data` con los `fields` recibidos y el archivo. Para `profile-photo`, termina guardando `key` como `profilePhotoKey` en el perfil; no la registres en la biblioteca.
3. **Sin `action`**, registra logos y fondos enviando `items`, una lista no vacía con los objetos `meta` anteriores. Las acciones de recursos personalizados se describen abajo. Son obligatorios `kind`, `id` y `key` propia, bajo `logos/` o `home-backgrounds/` del usuario, sin `..`. Puedes incluir `name`, `fileName` y `sizeBytes`. Para fondos, `contentType` es obligatorio: contrasta tipo y tamaño real en S3. Para logos, guarda los metadatos sin esa comprobación.

   **200** con `ok`, `count` y `userId`. Sustituye por `id` y conserva hasta 100 elementos por categoría. **400** por lista, clase, identificador o clave incorrectos, `HomeBackgroundObjectNotFound` o `InvalidHomeBackgroundObject`.

### Recursos personalizados privados

**Excepción EMPAREJA2.** Solo cuentas con `empareja2StylesEnabled: true` pueden usar `/v2/user/media?action=empareja2-styles`. GET devuelve paquetes con `scenario`, `assets.card`, `selectedId` y paginación por `cursor`. POST `{sizeBytes}` prepara la subida privada de un PNG (5 MiB, 1024 px por lado como máximo); tras la subida, POST `{id,name,slot}` lo registra (`scenario` o `card`). POST `{id,name,scenario,assets:{card}}` agrupa ambos identificadores. PUT `{selectedId}` conserva la antigua preferencia de cuenta por compatibilidad, pero ya no determina el estilo de las partidas nuevas: este se elige [por partida](organizador.md#qué-se-puede-editar).

La importación visual externa está aplazada en la rama local `feat/external-asset-packs` de frontend y backend. En `dev` se muestran los originales ya configurados, sin desplegables, prompts ni importadores. Las acciones `asset-upload-url`, `asset-register` y `asset-pack-register` devuelven 410 `CustomVisualsUnavailable`.

Se conserva la infraestructura privada, sin eliminar tablas. Las lecturas `GET /v2/user/media?action=assets` y `action=asset-packs&gameType=STACK` mantienen su ámbito por organizador y paginación (`items`, `nextCursor`, `cursor`), pero no permiten aplicar recursos a partidas ni premios. Sin tabla o bucket configurados devuelven 503 `AssetLibraryUnavailable`.

Las parejas privadas de EMPAREJA2 conservan su editor tradicional de nombres e imágenes. El catálogo privado de premios, logos, fondos de la portada y demás bibliotecas no se retiran.

**Limpieza de dev.** Desde el repositorio backend, `..\.venv\Scripts\python.exe scripts\remove_custom_visuals_dev.py --account <cuenta>` inventaría sin escribir las referencias, registros y claves exactas de los prefijos exclusivos `custom-assets/staged/` y `custom-assets/committed/`. Tras revisar los recuentos, repite con `--apply <review>` usando el digest devuelto. Comprueba cuenta, región, stack de dev, revisiones y ausencia de escritores; rechaza cambios de alcance y detiene el borrado de archivos si quedan referencias. Incluye versiones S3 si existen y verifica el resultado. No borra tablas, buckets, parejas ni premios; no despliega. La rama de feature conserva código, no los archivos remotos eliminados.

### `PUT /v2/user/media` — Seleccionar logo o guardar tema

Envía una de estas variantes:

- `{"kind":"logo","mediaId":"logo-aula"}`: el identificador debe existir en `logo.items`.
- `{"kind":"appearance","appearance":{"themeMode":"light","colors":{"primary":"#123456","accent":"#ABCDEF"}}}`: `themeMode` es `light` o `dark`. `colors` es opcional; si se omite se guarda `null`. Si se envía un objeto, debe tener exactamente `primary` y `accent` en formato `#RRGGBB`.

**200** `{"ok":true}`. **400** por clase no admitida, identificador ausente, tema o colores inválidos; **404** `MediaNotFound` si el logo no está registrado. Esta operación no selecciona fondos.

### `DELETE /v2/user/media` — Retirar una referencia

Requiere cuerpo con `kind` (`logo` o `home-background`) y `mediaId`. Ejemplo: `{"kind":"home-background","mediaId":"fondo-aula"}`. **200** `{"ok":true}` incluso si no existía. Si era el logo seleccionado, limpia `selectedId`. **No borra el objeto de S3.** **400** por clase incorrecta o identificador ausente.

Fuentes: [medios](../../src/media_api/lambda_function.py) · [pruebas de subida, registro y selección](../../tests/test_user_media_lambda.py).

## Cuestionarios y sorteos del propietario

Sustituye `{eventId}` por el identificador exacto del evento. La [capa HTTP](../../layers/stand_common/python/stand_common/http_api.py) lo copia a `gameId`; no hace falta repetirlo. En las tres operaciones, **400** `EventMismatch` si el cuerpo o la consulta contradicen la ruta, `InvalidJson` si el cuerpo no se interpreta como objeto; **403** `Forbidden` si `sub` no es el propietario; **404** `GameNotFound` si no existe.

### `GET /v2/events/{eventId}/quiz` — Exportar preguntas y respuestas

Sin cuerpo. Hay dos salidas **200** con `ok`, `gameId`, `questions` y `players`. Las preguntas incluyen `id`, `text`, `options` y, si existen, `type`, `min`, `max`. La lectura reúne todas las páginas internamente.

- **Sin consulta:** incluye `gameType`, `quizEnabled` y `raffleWinners` (siempre `[]`, no sirve para consultar ganadores). Las opciones añaden `answerId` a `title` y `payload`. Cada jugador incluye `playerId`, `quizRequired`, `quizCompleted`, `quizCurrentQuestion` y `quizAnswers`. Sin cuestionario, `quizEnabled` es `false` y `questions` está vacía, pero puede haber jugadores.
- **Con `?analytics=1`:** incluye `gameName` y `prizeEvents[]` (`kind`: `awarded` o `redeemed`, `timestamp`). Cada jugador incluye `playerId`, `completed`, `completedAt`, `answers`, `joinedAt` y datos de registro como `name`, `email` y `phone`. Trata esta respuesta como privada. Solo se contabilizan como canjes las entregas de premios de origen `stand`.

En analítica, **401** `Unauthorized` sin `sub`, **404** también si está eliminado y **500** `FormResponsesUnavailable` si falla la lectura. La exportación básica comprueba propietario (**403** también sin `sub`), pero no filtra `deletedAt`.

### `POST /v2/events/{eventId}/quiz` — Configurar el cuestionario clásico

Requiere `questions`, lista no vacía. Cada pregunta válida tiene `id` y `text`; `options` es opcional. Para cada opción indica `title` y `payload`. Ejemplo para `AULA01`:

```json
{"questions":[{"id":"q1","text":"¿Qué figura tiene tres lados?","options":[{"title":"Triángulo","payload":"AULA01_q1_a"}]}]}
```

Solo guarda esos campos; omite preguntas u opciones incompletas. Si cambia la configuración, marca el cuestionario como obligatorio y pendiente para los jugadores existentes, conservando respuestas previas. **200** con `ok`, `gameId`, `questions` (cantidad enviada), `prepared.playersSeen` y `prepared.playersUpdated`. Si no cambia, añade `unchanged: true` y ambos contadores valen cero.

**400** `MissingOrInvalidQuestions` si falta la lista, no es lista o está vacía; **401** `Unauthorized` sin `sub`; **409** `FormEditorRequired` si ya existe `formConfig`, o `QuizLocked` por bloqueo, cuestionario completado o escritura condicionada fallida. **500** `quiz_meta_error` si falla la normalización o el guardado, incluso si la lista no vacía no contiene ninguna pregunta válida.

Fuentes: [cuestionarios](../../src/forms_api/lambda_function.py) · [analítica](../../layers/stand_common/python/stand_common/form_responses.py) · [pruebas de ambos formatos y bloqueos](../../tests/test_form_responses.py).

### `POST /v2/events/{eventId}/raffle` — Sortear y guardar ganadores

Requiere cabecera `Idempotency-Key` (1–128 caracteres, patrón `[\w.:-]{1,128}`) y `numberOfWinners` positivo en el cuerpo. `applicableOnlyValidated` es opcional (`false`). Ejemplo: `Idempotency-Key: aula-sorteo-01` y `{"numberOfWinners":2,"applicableOnlyValidated":true}`. Aunque el analizador interno admite parámetros de consulta, la ruta HTTP rechaza cualquiera salvo `gameId`.

**Reintentos:** para el mismo propietario y evento, repite clave y cuerpo para recuperar el resultado guardado, incluso si fue un error del sorteo. No cambies de clave para resolver una ejecución pendiente: podrías iniciar otro sorteo.

**200** con `ok`, `gameId` y `winners` (nombres, no identificadores). Puede haber menos ganadores de los solicitados o ninguno. Siempre se excluye a quien tenga pendiente el formulario de sorteo.

- En el flujo clásico se respeta `raffleEligible`. Si se pide validación, se exige `validated` cuando corresponde o, en el flujo clásico sin validación por código, el cuestionario configurado si no hay `formConfig`. Con ganadores añade `gameType`, `onlyValidated`, `requestedWinners`, `selectedWinners` y `candidatePlayers`; sin ellos, `candidates`.
- En juegos por intentos con `rewardProgram`, el máximo es 100. Excluye ganadores previos e intentos excluidos o caducados. El filtro de validación exige intento terminado. Si todas las reglas de sorteo exigen seguimiento de Instagram, se comprueba en directo. Los premios se tramitan de forma asíncrona; la respuesta no acredita entrega.

**Errores:** **400** `InvalidDrawRequest`, `InvalidIdempotencyKey`, `InvalidNumberOfWinners` o `UnsupportedGameType` (`BASKET`); **401** `Unauthorized` sin `sub`; **403** `GameInactive`; **404** también si está eliminado; **409** `IdempotencyConflict` (otro cuerpo), `OperationPending` (sin resultado guardado), `StackClosing` o `StackPrizeConflict`; **500** `MissingGameType`, `DynamoError` o `internal_error`; **503** `InstagramVerificationUnavailable`.

Fuentes: [sorteo](../../src/draws_api/lambda_function.py) · [formularios](../../layers/stand_common/python/stand_common/game_forms.py) · [premios](../../layers/stand_common/python/stand_common/rewards.py) · pruebas de [selección](../../tests/test_raffle_web_winners.py) e [idempotencia](../../tests/test_v2_contract.py).

## Pago y confirmación de Stripe

### `POST /v2/billing/checkout` — Iniciar el pago

Cuenta Cognito, sin cuerpo. El servidor fija precio, cantidad (1) y destinos de retorno. Crea una cuenta `FREE` si hace falta. **200** con `ok`, `checkoutUrl` y `sessionId` para redirigir a Stripe. Si `EVENT_24H` sigue activo, devuelve en su lugar `ok`, `alreadyActive: true` y `user` (`userId`, `plan`, `activeUntil`), sin URL.

**401** sin `sub`; **500** por configuración incompleta, fallo de acceso a la cuenta o al crear o guardar la sesión. La clave de idempotencia de Stripe se deriva del usuario y del `requestId`, no de una cabecera del cliente. Dos solicitudes distintas pueden crear dos sesiones. **El retorno al navegador no activa el plan.**

### `POST /webhook/stripe` — Confirmar el pago

Sin Cognito. Stripe envía `Stripe-Signature` y el cuerpo original firmado. Solo se concede acceso si `type` es `checkout.session.completed`, `data.object.payment_status` es `paid` o `no_payment_required` y hay `data.object.metadata.userId` o, en su defecto, `data.object.client_reference_id`. Se requiere el `id` del evento para aplicar el pago. La sesión puede aportar `id`, `customer` y `payment_intent`.

Se registra el evento y se activa `EVENT_24H` en una transacción. Suma 24 h desde el vencimiento futuro o desde ahora. **200** `{"ok":true}` también para duplicados, otros tipos, sesiones sin pagar o sin usuario: el acuse no confirma una activación. Pese a la descripción amplia de SAM, no se gestionan aquí renovaciones de suscripciones.

**400** `Missing Stripe-Signature`, `Invalid signature` o `Missing Stripe event ID` al aplicar un pago sin identificador. **500** por configuración incompleta o `Webhook processing failed`.

Fuentes: [checkout](../../src/billing_checkout/lambda_function.py) · [webhook de Stripe](../../src/stripe_webhook/lambda_function.py) · [pruebas de sesión y deduplicación](../../tests/test_audit_recommendations.py).

## Notificaciones de Instagram

Ambas operaciones reciben peticiones de Meta sin Cognito. **503** `InstagramNotConfigured` o `InstagramConfigUnavailable` si no se obtiene la configuración.

### `GET /webhook/instagram` — Verificar la suscripción

Requiere tres parámetros de consulta: `hub.mode=subscribe`, `hub.verify_token` igual al configurado y `hub.challenge` no vacío. **200** con el reto literal en `text/plain` (por ejemplo, `12345`), no JSON. **403** `InvalidWebhookVerification` si no pasa la comprobación.

### `POST /webhook/instagram` — Procesar referencias y acciones de premio

Requiere `X-Hub-Signature-256` (`sha256=` seguido del HMAC-SHA256 hexadecimal del cuerpo original) y un objeto JSON UTF-8. Para vincular, envía `entry[].id`, `entry[].messaging[].sender.id` y `referral.ref` en el evento, `message` o `postback`. Si se indica `recipient.id`, debe coincidir con la cuenta de la entrada. Con mensajes directos habilitados, también reconoce acciones recientes de premio (`PREMIO` o respuesta rápida) con `timestamp` y `message.mid`.

**200** con `ok`, `processed` (acciones reconocidas) y `matched` (coincidencias con los registros). Una coincidencia no demuestra seguimiento ni entrega. Ejemplo sin acciones: `{"entry":[]}` → `{"ok":true,"processed":0,"matched":0}`. **403** `InvalidSignature` si falta o falla la firma; **400** `InvalidJson` por codificación o JSON inválidos o raíz distinta de objeto. Un cuerpo vacío firmado se trata como `{}`.

Fuentes: [webhook de Instagram](../../src/instagram_webhook/lambda_function.py) · [procesamiento de Meta](../../layers/stand_common/python/stand_common/instagram.py) · [pruebas de verificación y vinculación](../../tests/test_instagram.py).

## Consulta previa del navegador

### `OPTIONS /{proxy+}` — Comprobar CORS en GameApi

Sin JWT ni cuerpo. El navegador indica `Origin` y `Access-Control-Request-Method` (por ejemplo, `PUT`); puede añadir `Access-Control-Request-Headers`. La [Lambda de CORS](../../src/cors/lambda_function.py) no valida esos campos: devuelve **200** vacío, `Access-Control-Allow-Origin: *`, `Access-Control-Allow-Methods: GET, POST, PUT, PATCH, DELETE, OPTIONS` y `Access-Control-Allow-Headers: authorization, content-type, if-match, idempotency-key`.

No hay errores explícitos en esta Lambda. SAM también configura CORS en API Gateway, que puede responder directamente. Un preflight correcto no concede acceso a la operación posterior; el navegador puede bloquear cabeceras no permitidas.
