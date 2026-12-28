[Índice de API](README.md)

# Participante: del código del evento al canje

**Práctica.** Consulta la ficha del evento, verifica el correo, abre una sesión y lee `me` antes de jugar. Al terminar, vuelve a leer `me`: guardar una puntuación no garantiza un premio.

Estas son las 21 operaciones de `StandParticipantApi` en [SAM](../../template.yaml). Las rutas se añaden a la URL de `GameApi` (etapa `prod`). Los ejemplos son independientes y ficticios; `→` separa entrada y salida. Se muestran fragmentos de respuesta y se sustituyen los valores privados por marcadores entre `<…>`.

## Convenciones y acceso

- Sustituye `{eventId}` por el código de unión: seis caracteres de `0123456789ABCDEFGHJKMNPQRSTUVWXYZ`, por ejemplo `ABC123`. La API lo llama `gameId` en los datos. No hace falta repetirlo: si difiere en consulta o cuerpo, devuelve **400** `EventMismatch`.
- Las rutas tienen `Authorizer: NONE` en SAM, pero **toda ruta con `/me`** exige `Authorization: Bearer <playerToken>` de participante, no un JWT de Cognito. Falta la cabecera o el esquema: **401** `MissingPlayerToken`. Token inválido, caducado o de otro evento: **403** `InvalidPlayerToken` o `TokenGameMismatch`, salvo el canje con sesión indicado abajo.
- No envíes `playerToken` en la consulta ni en el cuerpo de **ninguna** ruta pública: **400** `UseBearerToken`. Algunos tests llaman al manejador interno después de esa transformación. En los GET de `me`, `?action=…` produce **405** `MethodNotAllowed`.
- GET usa parámetros de consulta; POST, un objeto JSON (`Content-Type: application/json`). `{}` indica que no hacen falta datos adicionales. JSON inválido: **400** `InvalidJson`. Salvo indicación contraria, éxito **200** JSON. No registres códigos, tokens ni URL firmadas.
- Los errores HTTP de Lambda incluyen `ok:false`, `code`, `message` y `requestId`; normalmente también `error`. Ejemplo: `{"ok":false,"error":"InvalidGameId","code":"InvalidGameId","message":"InvalidGameId","requestId":"peticion-demo"}`. Un fallo inesperado da **500** `InternalError`. En respuestas 5xx se ocultan detalles.
- Cuando se exige afiliación a Kivly, el alta, la lectura del jugador, la foto o el juego pueden fallar con **403** `KivlyMembershipRequired`, **409** `KivlyConnectionRequired` o `KivlyDuplicateParticipation`, **503** `KivlyUnavailable`. Si hay `retryAfter`, espera los segundos indicados.

Fuentes: [router](../../src/participant_api/lambda_function.py), [frontera HTTP](../../layers/stand_common/python/stand_common/http_api.py), [códigos y tokens](../../layers/stand_common/python/stand_common/utils.py), [pruebas HTTP](../../tests/test_public_web.py).

## 1. Explorar sin sesión

Estas tres consultas solo necesitan el evento. Errores comunes: **400** `InvalidGameId`, **404** `GameNotFound` (también si se está eliminando), **403** `GameInactive`. Un evento con `lifecycleState` puede seguir visible aunque no admita altas. La ficha y la clasificación también contemplan el cierre de premios de STACK, DRIVE y CROSS.

### `GET /v2/public/events/{eventId}`

Lee `gameType`, `capabilities`, `isActive`, `joinUrl`, `participantFields`, `formConfig`, contadores y configuración específica del juego. Según el evento incluye `ranking` (hasta 10), `recentPairs`, `loyalty`, `instagram`, `prizeCatalog` o `rewardRules`. Usa `capabilities.actions` para elegir la jugada, no para construir todas las URL automáticamente.

`ABC123` → `{"ok":true,"gameId":"ABC123","gameType":"STACK","joinUrl":"/play/ABC123","capabilities":{"configVersion":1,"actions":["start","finish"],"attempts":true,"ranking":true},"playerCount":8}`.
El fondo y los elementos se leen de `gameStyle` (`scenario`, `assets`), salvo en CROSS (`crossConfig.scenario`, `crossConfig.character`) y STACK (`stackConfig.scenario`, `stackConfig.skin`). En estos dos juegos se usa la configuración del intento una vez iniciado. En instantáneas antiguas de STACK sin `scenario`, el fondo corresponde a `skin`.

EMPAREJA2 puede incluir `visualScenario` y `visualAssets.card` con URL temporales del paquete privado seleccionado al crear la partida. No se publica la biblioteca del organizador. En los demás casos se usan los originales. Las referencias externas antiguas no se emiten ni se aplican; se mantienen las parejas privadas seleccionadas para EMPAREJA2.

**400** `UnsupportedGameType`, `InvalidParticipantFields` o configuración inválida, por ejemplo `InvalidGameStyle` o `InvalidStackConfig`.

### `GET /v2/public/events/{eventId}/catalog`

Con `demo=home` devuelve únicamente las parejas compartidas fijas de la demostración, también en el editor de borradores. No consulta la selección del evento ni las parejas privadas. `expiresIn` indica la vigencia de las imágenes en segundos.

Solo EMPAREJA2. Lista parejas, no premios. Consulta opcional: `offset` entero ≥ 0 (0), `limit` entero ≥ 1 (6; se recorta a 12). La lista y la asignación usan las parejas seleccionadas para el evento, incluidas las privadas elegidas, nunca el resto del catálogo privado. Sin selección explícita se usan las primeras `numPairs` compartidas o todas si no hay límite. Cada pareja contiene dos personajes con `name` e `imageUrl` temporal o nula. Una selección no disponible devuelve 409 `PairSelectionUnavailable`.

`?offset=0&limit=1` → `{"pairs":[{"characters":[{"name":"Sol","imageUrl":null},{"name":"Luna","imageUrl":null}]}],"total":3,"offset":0,"limit":1,"hasMore":true,"expiresIn":120}`.
**400** `InvalidPagination` o `InvalidGameType`.

### `GET /v2/public/events/{eventId}/leaderboard`

Para T1MER, STACK, BASKET, DRIVE y CROSS. `limit` opcional: 1–100, por defecto 10. `results` incluye posición, jugador, foto, puntuación y `timer` en T1MER o `finishedAt` en los demás. Si existe clasificación definitiva, aparecen `closeCycle` y `finalizedAt`.

`?limit=1` → `{"gameType":"T1MER","limit":1,"results":[{"rank":1,"playerId":7,"username":"Luz","timer":10.02,"score":20}],"provisional":true}`.
**400** `InvalidLimit` (no se recorta) o `UnsupportedGame`.

Fuentes: [ficha](../../src/participant_api/participant_api/overview.py), [catálogo](../../src/participant_api/participant_api/public_catalog.py), [clasificación](../../layers/stand_common/python/stand_common/leaderboard.py).

## 2. Verificar el correo y abrir sesión

Ambos POST son **sin Bearer**. Exigen evento válido, existente y abierto a altas: **400** `InvalidGameId` o `unsupported_game_type`, **404** `GameNotFound`, **403** `GameInactive`. El servicio de verificación puede devolver **503** `VerificationUnavailable`.

### `POST /v2/public/events/{eventId}/email/request`

**Alta.** Envía `email` (hasta 254 caracteres), `username` (1–100), `consent:true` y los campos obligatorios de la ficha. `language` admite `es` (por defecto) o `en`.

- Consulta `enabled` y `required` para `phone`, `address`, `company`, `sex` (`male` o `female`) y `birthDate` (`AAAA-MM-DD`, no futura). `jobTitle` es opcional si está habilitado. La foto se sube después.
- `phone` admite 3–64 caracteres, al menos tres dígitos, `+` inicial opcional, espacios, guiones y paréntesis. Kivly o la notificación de premios por correo pueden hacerlo obligatorio. Si hay fidelización, envía `loyaltyConsentVersion` igual a `loyalty.consentVersion` tras aceptar las condiciones.

`{"email":"luz@example.invalid","username":"Luz","consent":true}` → `{"ok":true,"challengeId":"<reto>","emailMasked":"l***@example.invalid","expiresAt":"2030-05-01T10:10:00Z","resendAvailableAt":"2030-05-01T10:01:00Z"}`. El código solo llega por correo. Dura 10 minutos; reenvío a partir de 60 segundos, sujeto a cuotas (5 por destinatario y hora en SAM).

**Reanudar.** `{"mode":"resume","email":"luz@example.invalid"}` → el mismo tipo de reto, o **200** `{"detailsRequired":true,"fields":{"username":true,"consent":true},"existingPlayer":false,"knownClient":false}`. En el segundo caso aún no se envía correo: repite con los datos que faltan. Si `fields.loyaltyConsent` es verdadero, usa la `loyaltyConsentVersion` devuelta. No sobrescribas datos existentes.

**400** `ConsentRequired`, `missing_username`, `invalid_email`, `missing_phone`, `invalid_phone`, `InvalidLanguage`, `KivlyConsentRequired` o `UnexpectedResumeField`; **429** `EmailRateLimited`; **502** `EmailDeliveryFailed`. Los dos últimos pueden incluir `retryAfter`.

### `POST /v2/public/events/{eventId}/sessions`

Envía el `challengeId` recibido y `code` como **cadena de seis dígitos**. Se usan los datos verificados, no un perfil nuevo en este POST. La sesión devuelve `assignment` según el juego y `playerToken` (12 h por defecto). `alreadyJoined:true` identifica la recuperación de una participación previa.

`{"challengeId":"<reto>","code":"012345"}` → `{"ok":true,"gameId":"ABC123","gameType":"STACK","playerToken":"<sesión>","assignment":{"playerId":7,"participantName":"Luz"},"alreadyJoined":false}`.

**400** `InvalidVerificationCode`; **403** `VerificationRequired` o `player_limit_reached`; **409** `VerificationSuperseded` o `VerificationUsed`; **410** `VerificationExpired`; **429** `VerificationAttemptsExceeded` al quinto fallo; **503** `race_condition_retry_exhausted`. Un reintento correcto con el reto todavía vigente puede recuperar al mismo jugador.

Fuentes: [registro](../../src/participant_api/participant_api/registration_api.py), [verificación](../../layers/stand_common/python/stand_common/email_verification.py), [alta web](../../layers/stand_common/python/stand_common/game_runtime/enrollment.py), [pruebas de reanudación](../../tests/test_email_verification.py).

## 3. Estado, cuestionario y foto · Bearer

### `GET /v2/public/events/{eventId}/me`

Recupera el estado del jugador de ese evento. Sin parámetros adicionales. `assignment` depende del juego: personaje y `validationCode` en EMPAREJA2; letra y `play` en LETRAS; resultado de RULETA; puntuación o intento en juegos con clasificación. En IMPOSTOR solo se ve el rol propio y la palabra si el rol es `crew`; no hay acción pública de voto.

`ABC123` → `{"ok":true,"gameId":"ABC123","gameType":"IMPOSTOR","playerToken":"<sesión>","assignment":{"playerId":7,"impostor":{"phase":"word_round","role":"impostor","word":null}},"quiz":{"completed":false},"prizes":[]}`.

También puede incluir `nativePrizes`, `rewardSummary`, `prizeNotification`, `instagram` o `prizeOutcome` (`pending`, `won`, `lost`, `not_applicable`). **404** `PlayerNotFound` o `GameNotFound`; **403** `GameInactive` en ciertos juegos con intento; **400** `UnsupportedGameType`. Estos errores de lectura se aplican también al alias, al listado de premios y a las operaciones que devuelven el estado completo.

### `GET /v2/public/me`

Alias del anterior: deduce el evento del Bearer. Sin consulta → `{"gameId":"ABC123","assignment":{"playerId":7}}`. Devuelve el mismo estado y errores; si se indica `?gameId=XYZ123` y no coincide, **403** `TokenGameMismatch`.

### `POST /v2/public/events/{eventId}/me/quiz`

Copia `quiz.revision` de `me` y envía `answers` con **exactamente** los identificadores de `quiz.questions`. Para `single`, un `payload` de opción; para `multiple`, una lista no vacía de valores distintos; para `rating`, un entero entre `min` y `max`. No envíes el título visible de la opción.

`{"revision":"<revisión>","answers":{"q1":"si","q2":["a","b"],"q3":4}}` → estado actualizado con `{"quiz":{"completed":true}}`. Repetir las mismas respuestas con la misma revisión es válido.

**400** `InvalidQuizAnswers`; **409** `QuizDisabled`, `FormChanged`, `QuizAlreadyCompleted` o `GameNotFinished` si `moment` es `after_game`. Si es `after_registration`, jugar antes de responder da **409** `QuizRequired`; si es `prize`, se ocultan los tokens y se bloquean canje y pase hasta responder.

### `POST /v2/public/events/{eventId}/me/photo`

Sube la foto del jugador del evento indicado. Requiere `participantFields.profilePhoto.enabled` y que el evento coincida con el de la sesión.

### `POST /v2/public/me/photo`

Alias de la anterior: deduce el evento del token. Ambas rutas aceptan las mismas dos acciones:

1. `{"action":"upload-url","contentType":"image/png","sizeBytes":2048}` → `{"ok":true,"uploadUrl":"<destino>","uploadFields":{"key":"<clave>"},"photoKey":"<clave>"}`. Se admiten `image/jpeg`, `image/png`, `image/webp` y de 1 a 5 242 880 bytes. Haz un POST multipart al destino firmado en 300 s con **todos** los `uploadFields` devueltos y el archivo.
2. `{"action":"complete","photoKey":"<clave>"}` → `{"ok":true,"profilePicUrl":"<URL temporal>"}`. Usa la clave exacta. Se comprueban pertenencia, tamaño, tipo y firma del archivo. Repetir `complete` con la misma clave devuelve la URL; no permite reemplazar la foto.

En ambas: **400** `ProfilePhotoDisabled`, `InvalidPhotoAction`, `UnsupportedPhotoType`, `InvalidPhotoSize`, `InvalidPhotoKey`, `PhotoNotUploaded` o `InvalidPhoto`; **404** `PlayerNotFound`; **409** `PhotoAlreadyUploaded`; **503** `PhotoStorageUnavailable`.

Fuentes: [estado](../../src/participant_api/participant_api/player_api.py), [vista privada de IMPOSTOR](../../layers/stand_common/python/stand_common/games/impostor/view.py), [cuestionarios](../../layers/stand_common/python/stand_common/game_forms.py), [foto](../../src/participant_api/participant_api/photos.py).

## 4. Jugar · Bearer

### `POST /v2/public/events/{eventId}/me/play/{action}`

Sustituye `{action}` por uno de los cuatro valores siguientes. **No** uses `start` ni `finish` aquí, aunque aparezcan en `capabilities.actions`: devuelven **400** `UseAttemptResource`. Para eso existen los dos recursos de intento de la sección siguiente.

En jugadas e intentos: **400** `InvalidGameId`, `UnsupportedAction` o `UnsupportedGameType` si no corresponde al juego; **403** `GameInactive`; **404** `GameNotFound`. Si falta el jugador, `PlayerNotFound` es **403** para `score` y `validate`, **404** para el resto. Puede exigirse el cuestionario de alta. La política actual fija `playMode:mobile` y `joinChannel:web`.

#### EMPAREJA2 · `validate`

Envía `codes` con dos códigos de validación, incluido el propio. `{"codes":["1234","5678"]}` → `{"valid":true,"pairId":"grupo-1","players":[{"playerId":7},{"playerId":8}]}`. Se registra la pareja. Comprueba `valid`: **200** con `{"valid":false,"reason":"different_pair"}` también es posible (`same_code`, `code_not_found`, `already_validated`, entre otros).

**400** `BadRequest` por cantidad incorrecta, `UseParticipantPlayAction` si se intenta usar en LETRAS; **403** `MustIncludeOwnCode`.

#### LETRAS · `play`

La terminación es `/me/play/play`. Envía `move`, `revision` entera de `assignment.play` (inicialmente 0) y `requestId` de 8–80 caracteres alfanuméricos ASCII, `_` o `-`. Para `move:"code"`, añade `code` de cuatro dígitos en texto. Para `move:"reset"`, omítelo. Reutiliza el último `requestId` solo para repetir la misma petición.

`{"move":"code","code":"1234","revision":0,"requestId":"jugada-01"}` → estado con `{"assignment":{"play":{"phase":"collecting","revision":1,"slots":["S",null,null]}}}`. Completar la palabra exige haber incluido el código propio y devuelve `phase:"finished"` y `result:"won"`. `{"move":"reset","revision":1,"requestId":"jugada-02"}` → `{"assignment":{"play":{"phase":"idle","revision":2}}}` si no se ha terminado.

**400** `InvalidPlayFields`, `InvalidMove`, `InvalidRequestId`, `InvalidCode`, `CodeNotFound` o `LetterNotNeeded`; **403** `MustIncludeOwnCode`; **409** `PlayChanged` (vuelve a leer `me`), `CodeAlreadyUsed`, `AlreadyValidated` o `AlreadyFinished`.

#### T1MER · `score`

Envía `timer` en segundos (número finito no negativo o texto numérico) y `score` entero, sin `action`. `{"timer":"10.020","score":20}` → `{"ok":true,"playerId":7,"timer":10.02,"score":20,"rank":1,"provisional":true}`. Se guarda la puntuación enviada, no se deduce del cronómetro. Solo se admite una.

**400** `MissingFields`, `InvalidAction`, `invalid_timer`, `invalid_score` o `already_scored`.

#### RULETA · `spin`

`{}` → `{"ok":true,"playerId":7,"result":{"panel":{"label":"Azul"},"index":2,"spunAt":"2030-05-01T10:30:00Z"}}`. El servidor elige el panel y devuelve también `result.configSnapshot`. Un nuevo envío recupera el giro guardado; no permite elegir panel.

**400** `InvalidRuletaFields` o `InvalidRuletaConfig`; **409** `NoPrizesAvailable` o `RuletaSpinConflict`; **500** `PrizeStorageUnavailable`.

Fuentes: [acciones](../../src/participant_api/participant_api/gameplay.py), [registro de juegos](../../layers/stand_common/python/stand_common/game_runtime/registry.py), [EMPAREJA2](../../layers/stand_common/python/stand_common/games/empareja2/validation.py), [LETRAS](../../layers/stand_common/python/stand_common/games/letras/commands.py), [T1MER](../../layers/stand_common/python/stand_common/games/t1mer/scoring.py), [RULETA](../../layers/stand_common/python/stand_common/games/ruleta/commands.py).

## 5. Intento único: STACK, BASKET, DRIVE y CROSS · Bearer

### `POST /v2/public/events/{eventId}/me/attempts`

El cliente elige `attemptId`: 1–128 caracteres alfanuméricos ASCII, `_` o `-`. Envía solo ese campo. Conserva el identificador y la configuración inicial del servidor, aunque la ficha cambie.

`{"attemptId":"ronda-7"}` → `{"ok":true,"attemptId":"ronda-7","status":"started","startedAt":"2030-05-01T10:00:00Z","configVersion":"1","configSnapshot":{"configVersion":"1"}}` en DRIVE. BASKET añade `serverNow` y `expiresAt`. Repetir el mismo identificador recupera el intento o el resultado ya terminado; otro no abre una segunda partida.

**400** `InvalidAttemptId` o `InvalidAction` si `action` no coincide con `start`; **409** `AttemptAlreadyStarted`, `AttemptExpired`, `StackClosing` o `StackClosed`.

### `POST /v2/public/events/{eventId}/me/attempts/{attemptId}/finish`

Pon el identificador de inicio en la ruta. Si lo repites en JSON debe coincidir (**400** `AttemptMismatch`); si envías `action`, solo se acepta `finish` (**400** `InvalidAction`). No envíes `score`, `timer` ni la configuración. Cada juego requiere su propia evidencia:

| Juego | Cuerpo de ejemplo y reglas | Errores específicos |
|---|---|---|
| STACK | `{"placements":[{"axis":"x","offset":0,"perfect":true},{"axis":"z","offset":3,"perfect":false}]}`. Lista no vacía; alterna `x`, `z` desde `x`. Desplazamiento numérico dentro del recorrido y `perfect` booleano coherente con la tolerancia. Termina con un fallo sin solapamiento. El servidor reproduce la secuencia y comprueba el tiempo mínimo. | **400** `InvalidPlacements`, `InvalidAttemptTime`. |
| BASKET | `{"shots":[{"atMs":1000,"vx":0,"vy":8000,"vz":-7000}]}`. 0–14 tiros; cuatro enteros por tiro. `atMs` de 0 a 29999, separación ≥ 2200 ms; `vx` de −5000 a 5000, `vy` de 6000 a 10000 y `vz` de −11000 a −5000. Cierra desde el mayor de 30 s y último tiro + 2 s, con 120 s de margen. | **400** `InvalidShots`; **409** `AttemptTooEarly`, `AttemptExpired`. |
| DRIVE | `{"distance":125,"reason":"offroad"}`. Distancia entera en metros de 0 a 1 000 000. `reason` opcional: `collision` por defecto, `offroad` o `interrupted`. | **400** `InvalidDistance`, `InvalidDriveFields`. |
| CROSS | `{"distance":42,"reason":"lag"}`. Mismo intervalo, pero `reason` obligatorio: `collision`, `lag` o `interrupted`. | **400** `InvalidDistance`, `InvalidCrossFields`. |

Salida para CROSS → `{"ok":true,"attemptId":"ronda-7","status":"finished","score":42,"rank":2,"provisional":true}`. También se devuelven `finishedAt` y `scoreUpdatedAt`. `rank` puede ser nulo. Repetir la misma evidencia recupera el resultado; en DRIVE y CROSS se compara la distancia, no el motivo.

**409** `AttemptNotStarted`, `AttemptConflict` o `AttemptExpired`. En `rewardState:"closing"` se permite intentar finalizar aunque el evento ya no esté activo. En ambas rutas puede haber **503** `StackPrizeConflict`. **Particularidad:** los campos adicionales producen **400** `InvalidDriveFields`, `InvalidCrossFields` o `InvalidStackFields`; el filtro público usa este último también para BASKET.

Fuentes: [STACK y estados HTTP](../../layers/stand_common/python/stand_common/games/stack/rules.py), [BASKET](../../layers/stand_common/python/stand_common/games/basket/scoring.py), [tiros](../../layers/stand_common/python/stand_common/games/basket/rules.py), [distancia](../../layers/stand_common/python/stand_common/game_runtime/distance.py), [DRIVE](../../layers/stand_common/python/stand_common/games/drive/rules.py), [CROSS](../../layers/stand_common/python/stand_common/games/cross/rules.py), [pruebas de intento](../../tests/test_cross.py).

## 6. Premios, entrega y pases

En `prizeCatalog`, `rewardRules[].prizes` y los premios concedidos, `modelId`
identifica un modelo incluido. Para un estilo privado, `visualAsset` contiene
`id`, `name`, `contentType` y `url` firmada durante una hora. Muestra un
`image/png` directamente; para `model/gltf-binary`, usa el PNG de `previewAsset`
en vistas estáticas o sin WebGL. Actualiza las URL mediante una nueva lectura.
Sin estilo, muestra solo el nombre, nunca la foto histórica de `imageUrl`.

### `GET /v2/public/events/{eventId}/me/awards`

**Bearer**, sin consulta. Reutiliza la lectura de `me` y sus errores. `prizes` conserva el formato anterior; `items` concatena `nativePrizes` y `rewardSummary.awards`. No consultes solo una lista. `ABC123` → `{"ok":true,"prizes":[],"items":[{"id":"<awardId>","source":"stand","name":"Taza","state":"available","token":"<premio>"}]}`. El `token` puede ser nulo por estado, canal de entrega o cuestionario pendiente.

### `POST /v2/public/events/{eventId}/me/awards/{awardId}/redeem`

**Bearer y token de premio.** Usa el `id` de `items` como `{awardId}` y su `token` como `prizeToken`. Evento, jugador y premio deben coincidir; si falta o falla una de las dos credenciales tras leer la cabecera, **403** `InvalidPrizeToken`. No sirve un token antiguo sin identificador de premio.

`{"prizeToken":"<premio>"}` → `{"ok":true,"kind":"award","playerId":7,"delivered":true,"label":"Luz","prize":{"name":"Taza"}}`. Marca la entrega de un premio Stand; no es una consulta.

### `POST /v2/public/redeem`

**Sin Bearer.** Variante de canje por `prizeToken` vigente. El token determina evento, jugador y premio. `gameId` opcional debe coincidir. Admite premios con identificador y formatos anteriores: validación o sorteo de EMPAREJA2 y clasificación de STACK.

`{"prizeToken":"<premio>","gameId":"ABC123"}` → `{"ok":true,"kind":"validation","delivered":true,"playerId":7,"prize":{"name":"Taza"}}`. Aquí el token inválido o caducado da **400** `InvalidPrizeToken`; también **400** `TokenGameMismatch` o `UnsupportedGameType`.

**Ambos canjes:** **400** `NotEligible`; **403** `GameInactive` en ciertos eventos antiguos; **404** `GameNotFound` o `PlayerNotFound`; **409** `QuizRequired`, `AlreadyDelivered`, `PrizesCalculating` o `InventoryNotAssigned`. No confirmes una segunda entrega tras un conflicto.

### `POST /v2/public/events/{eventId}/me/reward-email/retry`

**Bearer.** Reencola un envío propio solo si `emailState` era `failed` y el premio está `available` o `confirmed`. `awardId` es `award_` seguido de 64 dígitos hexadecimales en minúsculas.

`{"awardId":"<awardId>"}` → `{"ok":true,"emailState":"pending"}`. No confirma recepción. **400** `InvalidAwardId`; **409** `EmailNotRetryable` si no cumple las condiciones.

### `GET /v2/public/wallet/pass`

**Sin Bearer.** Consulta obligatoria `token` (de premio, no de sesión) y `platform`. No equivale al canje: permite verificar un token caducado, pero comprueba disponibilidad y cuestionario. No compartas la URL.

- `?token=<premio>&platform=apple` → **200** archivo `stand-award.pkpass` de tipo `application/vnd.apple.pkpass`.
- `?token=<premio>&platform=google` → **302** con `Location: <URL de guardado>`, sin JSON.

**Límite del despliegue:** la ruta existe, pero SAM no activa `STAND_WALLET_PASSES_ENABLED`; sin ese ajuste en `true` devuelve **503** `WalletPassUnavailable` antes de validar parámetros. También puede fallar por credenciales del proveedor. Si está activa: **400** `InvalidPrizeToken` o `InvalidWalletPlatform`; **404** `PrizeNotFound`; **409** `QuizRequired`.

Fuentes: [premios y pases](../../src/participant_api/participant_api/reward_api.py), [entrega](../../layers/stand_common/python/stand_common/rewards.py), [prueba de coincidencia de tokens](../../tests/test_v2_contract.py).

## 7. Fidelización y redes · Bearer

Estas operaciones deducen el jugador de la sesión. No envíes identificadores de cliente ni credenciales externas. **404** `GameNotFound` o `PlayerNotFound` si no se pueden recuperar los datos.

### `POST /v2/public/events/{eventId}/me/kivly/reward`

Solicita o recupera la recompensa de finalización de **STACK**. `{}` → `{"ok":true,"gameId":"ABC123","playerId":7,"reward":{"status":"confirmed","name":"Bebida","appleWalletUrl":null,"googleWalletUrl":null}}`. También puede quedar `pending` o no haber recompensa (`none`). Con `lifecycleState` o `prizeProgram` en el intento devuelve `none`: revisa `me` y sus premios.

**400** `InvalidGameId` o `UnsupportedGameType` (también para CROSS, aunque admita afiliación); **403** `GameInactive`; **409** `QuizRequired`, `KivlyGameNotFinished`, `KivlyConnectionRequired`, `KivlyRewardUnavailable` o `KivlyRewardBusy`.

### `POST /v2/public/events/{eventId}/me/instagram/link`

Crea o reutiliza el enlace personal de chat. `{}` → `{"ok":true,"instagram":{"required":true,"chatUrl":"<enlace>","linked":false,"status":"not_linked"}}`. Abrirlo no acredita por sí solo el seguimiento. **400** `InstagramNotEnabledForGame`; **409** `InstagramLinkChanged` si cambió el vínculo durante la operación.

### `POST /v2/public/events/{eventId}/me/instagram/check`

Intenta liberar premios reservados por seguimiento y relee el estado. `{}` → `{"ok":true,"instagram":{"linked":true,"status":"following","isFollowing":true}}`. `ok:true` no significa que siga la cuenta: pueden aparecer `not_linked`, `not_following` o `isFollowing:null`. Sin premios pendientes aplicables no se fuerza una consulta externa. **400** `InstagramNotEnabledForGame`; **404** `GameNotFound` también si se archivó.

Fuentes: [recompensa Kivly](../../layers/stand_common/python/stand_common/kivly_rewards.py), [afiliación](../../layers/stand_common/python/stand_common/kivly_registration.py), [enlace y seguimiento](../../layers/stand_common/python/stand_common/instagram.py), [liberación de premios](../../layers/stand_common/python/stand_common/rewards.py).
