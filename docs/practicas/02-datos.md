# 02 · Dónde vive cada dato

[Índice](../README.md) · Anterior: [Arquitectura](01-arquitectura.md) · Siguiente: [Registro y juego](03-partida.md)

**Objetivo.** Localizar la configuración de `ABC123`, la partida del jugador
7 y sus premios sin confundir tres cosas distintas: evento, participación y
adjudicación.

## 1. Leer una clave de DynamoDB

Una **tabla** almacena registros llamados *ítems*. La clave de partición
(**PK**) agrupa datos; la de ordenación (**SK**), si existe, distingue
registros dentro del grupo. En `players`, `gameId=ABC123` selecciona el evento;
añadir `playerId=7` identifica una sola participación. El jugador 7 de otro
evento puede ser otra persona.

Un **GSI** es un índice secundario: ordena una copia de ciertos atributos
por otra clave. Puede tardar en reflejar una escritura. El **TTL** marca
cuándo caduca una fila; DynamoDB la elimina después, no necesariamente en
ese instante. Por eso el backend también comprueba la caducidad.

```mermaid
flowchart LR
    U[Cuenta] -->|ownerUserId| E[Evento ABC123]
    E -->|gameId| P[Participaciones]
    E --> R[Contadores y códigos]
    E --> C[Clasificación por ciclo]
    P -->|gameId y playerId| A[Unidades de premio]
    A --> I[Movimientos del organizador]
    E --> T[Tareas de cierre y reparto]
    T --> A
    V[Identidad de correo] --> P
    K[Registro Kivly si aplica] --> P
    F[Cliente del organizador] -->|Referencias| P
```

Las flechas representan vínculos que mantiene el código, **no** claves
foráneas ni borrados automáticos.

## 2. Diccionario de tablas

La [plantilla SAM](../../template.yaml) declara 13 tablas. El nombre físico
es `stand-{Environment}-` seguido del sufijo de la primera columna. En las
claves, el primer campo es la PK y el segundo la SK. Son cadenas salvo
`playerId` y `dueAt`, que son números. Los nombres lógicos `StandProd…` no
determinan por sí solos el entorno.

| Sufijo / recurso SAM | Clave primaria | Contenido y acceso alternativo |
| --- | --- | --- |
| `events` · `StandEventsV2` | `gameId` | Propietario, reglas, formulario, Home y ciclo. `gsi-ownerUserId` por `ownerUserId`; `gsi-gameName` por `gameName`. |
| `players` · `StandPlayersV2` | `gameId`, `playerId` | Perfil, asignación y progreso. `gsi-instagramPSID` por `instagramPSID`, `gameId`; `gsi-raffleEligible` por `eligibleForGameId`, `playerId`; `leaderboard` por `leaderboardId`, `leaderboardKey`. |
| `runtime` · `StandRuntimeV2` | `gameId`, `key` | Contadores, reservas de códigos y operaciones idempotentes. |
| `leaderboards` · `StandLeaderboardsV2` | `gameId`, `key` | Resultado consolidado por ciclo: manifiesto, páginas y posiciones. |
| `awards` · `StandAwardsV2` | `gameId`, `id` | Unidades adjudicadas, decisiones de reparto y referencias por jugador. Índice `pending-work`. |
| `reward-tasks` · `StandRewardTasksV2` | `gameId`, `id` | Cierres, adjudicaciones y solicitudes por Instagram. Índice `pending-work`. |
| `registrations` · `StandRegistrationsV2` | `id` | Solicitudes Kivly, reservas de identidad, bloqueos y estados de resolución. Índice `pending-work`. |
| `prize-inventory` · `StandPrizeInventoryTable` | `ownerId`, `key` | Saldos y movimientos por organizador y premio, compartidos entre eventos. |
| `client-index` · `StandClientIndexTable` | `clientId`, `recordKey` | Perfil de cliente y participaciones. `owner-clients` por `ownerUserId`, `clientId`. |
| `email-verification-table` · `StandEmailVerificationTable` | `id` | Desafíos de correo, destinatarios, límites e identidades. TTL `expiresAt` en registros temporales. |
| `user-table` · `StandProdUserTable` | `userId` | Perfil de cuenta, plan, medios, catálogo compartido y referencias privadas de integración. |
| `stripe-event-table` · `StandProdStripeEventsTable` | `eventId` | Identificador **de Stripe**, `userId`, `processedAt` y TTL `expiresAt`. Evita aplicar dos veces el mismo aviso mientras se conserva. |
| `catalog-table` · `StandProdCatalogTable` | `catalogId`, `pairId` | Preguntas por defecto, personajes de EMPAREJA2 y control de aportaciones. |

`pending-work` es un índice **distinto en cada una de las tres tablas**.
Su PK `work` clasifica el trabajo y su SK `dueAt` indica cuándo se puede
considerar. Solo proyecta claves. El worker vuelve a leer el registro antes
de procesarlo. Una fila sin esas claves no entra en el barrido.

## 3. Anatomía de un evento y un jugador

Estos son **fragmentos de registros**, no cuerpos para enviar a la API.
Se han omitido perfiles, credenciales y campos que no intervienen en el ejemplo.

```json
{
  "gameId": "ABC123",
  "ownerUserId": "organizador-demo",
  "gameType": "CROSS",
  "gameVersion": 1,
  "isActive": true,
  "maxPlayers": 50,
  "configRevision": 7,
  "type": {
    "CROSS": {"configVersion": "1", "character": "sudorin", "scenario": "barcelona"}
  }
}
```

```json
{
  "gameId": "ABC123",
  "playerId": 7,
  "validated": false,
  "type": {
    "CROSS": {
      "score": 125,
      "attempt": {
        "attemptId": "intento-7",
        "status": "finished",
        "finishedAt": "2026-01-15T12:00:00Z",
        "configSnapshot": {"configVersion": "1", "character": "sudorin", "scenario": "barcelona"}
      }
    }
  }
}
```

`type.CROSS` en el evento contiene **reglas**; en la participación contiene
**progreso**. `gameVersion` identifica la versión del plugin, `configVersion`
la de las reglas y `configRevision` la edición del evento. `validated` no
indica si se verificó el correo: para eso existen `verifiedAt` y `verificationMethod`.

| Bloque | Estructura y finalidad |
| --- | --- |
| [Evento](../../src/operator_api/operator_api/events.py) | `gameName` opcional, `ownerUserId`, `gameType`, `maxPlayers`, `joinChannel: web`, `playMode: mobile`, `createdAt`, `updatedAt`. La creación inicia `configRevision` en 0. |
| [Edición](../../src/operator_api/operator_api/event_setup.py) | `setupReview` conserva `version`, `revision`, `confirmedSections[]` y `completed`. `homeRevision` protege el diseño independientemente de la configuración del juego. |
| [Home](../../layers/stand_common/python/stand_common/home_canvas.py) | `homeCanvas` tiene `version`, `landscape` y `portrait`. Cada orientación contiene `background` e `items[]`; cada elemento tiene `id`, `type`, posición `x,y` y tamaño `w,h`. |
| [Formulario](../../layers/stand_common/python/stand_common/game_forms.py) | `participantFields` describe contactos y campos opcionales. `formConfig` contiene títulos, textos, idioma, apariencia, recursos y `quizMoment`: `disabled`, `after_registration`, `after_game`, `prize` o `raffle`. `quizOrder[]` ordena el mapa `quizQuestions` por ID. |
| [Participación](../../layers/stand_common/python/stand_common/game_runtime/enrollment.py) | `joinedAt`, `validationCode`, `validated`, nombre, correo verificado y campos habilitados. `type.<JUEGO>` agrupa asignación, `quizAnswers`, `quizCompleted` y progreso específico. La respuesta pública selecciona campos, no devuelve la fila privada. |
| [Resultados](../../layers/stand_common/python/stand_common/leaderboard.py) | En juegos puntuables: `score`, `scoreUpdatedAt` y, según el juego, `timer` o `attempt`. `leaderboardId` y `leaderboardKey` solo se proyectan para resultados válidos. |
| [Cierre](../../layers/stand_common/python/stand_common/game_lifecycle.py) | `isActive`, `lifecycleState`, `closeCycle`, `settledCycle` y `archivedAt` distinguen admisión, proceso, ciclo resuelto y archivo. No todos existen al crear el evento. |

**Ejemplo de cuestionario.** Una pregunta `single` guarda un `payload` de
sus opciones, una `multiple` una lista no vacía sin repetir y una `rating`
un entero entre `min` y `max`. El mapa de respuestas debe cubrir exactamente
los identificadores de las preguntas. Ejemplo: `{"q1":"azul","q2":["a","b"],"q3":4}`.

## 4. Cómo interpretar las demás filas

Los prefijos siguientes son convenciones internas. `<…>` representa un
valor variable, no texto que deba enviar el cliente.

| Consulta | Registros que la hacen posible |
| --- | --- |
| ¿Quedan plazas? | [Runtime](../../layers/stand_common/python/stand_common/event_runtime.py): `RUNTIME` contiene `playersCount`, `validatedCount`, `lastPlayerId` y marcas de tiempo. `CODE#<cuatro dígitos>` apunta a `playerId`. Tras una baja, el último ID puede superar el recuento. |
| ¿Se hizo ya el sorteo? | [Operaciones](../../layers/stand_common/python/stand_common/http_api.py): `OP#<huella>` guarda `digest` del cuerpo y después `response`. Si falta la respuesta, no se deduce que el sorteo no ocurrió. |
| ¿Quién quedó séptimo? | [Clasificación](../../layers/stand_common/python/stand_common/leaderboard.py): el manifiesto con `key=closeCycle` contiene `prefix` y `count`. `<prefix>#page#<offset>` contiene `results[]`; `<prefix>#player#<id>` permite recuperar `rank` sin recorrer páginas. |
| ¿Quién ya se registró? | [Correo](../../layers/stand_common/python/stand_common/email_verification.py): `challenge:` conserva estado, intentos y caducidad; `recipient:` identifica el último desafío y `rate:` los límites. `identity:` relaciona evento y correo normalizado con `playerId` **sin TTL**. |
| ¿A qué eventos asistió un cliente? | [CRM](../../layers/stand_common/python/stand_common/client_index.py): `clientId` depende del organizador y del correo. `PROFILE` resume el perfil y `participationCount`; `GAME#<evento>#PLAYER#<id>` enlaza una participación. |
| ¿Está confirmada la identidad del club? | [Resolución Kivly](../../layers/stand_common/python/stand_common/kivly_resolver.py): `registration:` guarda `gameId`, `locationId`, versiones de conexión y consentimiento, `phase`, `revision` y `state` (`pending`, `review_required`, `confirmed` o `failed`). La [reserva de participación](../../layers/stand_common/python/stand_common/kivly_participation.py) evita duplicar al mismo cliente en ese evento y local. |
| ¿Qué se va a repartir? | [Reglas](../../layers/stand_common/python/stand_common/rewards.py): el programa v3 `rewardProgram` contiene `catalog[]` y `rules[]`. Cada regla combina `condition` y `groups[]`; cada grupo contiene `allocations[]` con `prizeId` y `quantity`. `rewardStock` refleja el stock del evento. No confundir con el catálogo compartido de la cuenta. |
| ¿Quién recibió cada unidad? | [Adjudicaciones](../../layers/stand_common/python/stand_common/reward_data.py): `award_…` guarda `playerId`, `condition`, `prize`, `state` y, si procede, `emailState`. `allocation_…` registra una decisión por trabajo, jugador y regla. `PLAYER#…` agrupa referencias `records` o `grants`, no premios adicionales. |
| ¿Cuánto queda? | [Inventario](../../layers/stand_common/python/stand_common/prize_inventory.py): `BAL#<premio>` guarda `initialized`, `available`, `assigned`, `redeemed` y `revision`. `MOVE#…` documenta movimientos y unidades; `IMPORT#…` marca el avance de importaciones históricas. |
| ¿Qué falta por procesar? | [Tareas](../../src/reward_worker/lambda_function.py): `kind` diferencia `auto_close`, `lifecycle`, `close`, `grant` e `instagram_claim`. `work`, `dueAt` y `leaseUntil` controlan la recuperación y la exclusión temporal. |
| ¿Dónde están la cuenta y el pago? | [Cuenta](../../src/account_api/lambda_function.py): `plan`, `activeUntil`, `media`, `sharedPrizeCatalog` y referencias privadas como `kivlyConnection`. El [webhook](../../src/stripe_webhook/lambda_function.py) confirma el plan y registra el evento de Stripe en una transacción. |
| ¿De dónde vienen las preguntas y personajes? | `<JUEGO>#QUIZ#v1` aporta preguntas iniciales. [EMPAREJA2](../../layers/stand_common/python/stand_common/empareja2_contributions.py) usa `EMPAREJA2#CHARACTERS#v1` para `pairGroupId`, `characterId`, `characterName`, `imageKey`, y `EMPAREJA2#CONTRIBUTIONS#v1` para `COUNTER`, `LOCK#…` y `OP#…`. |

## 5. Ficheros fuera de DynamoDB

**S3** almacena objetos. `StandProdEmpareja2CharBucket` aloja recursos de
personajes y `UserMediaBucket` contiene medios de usuario, fotos, miniaturas
y recursos de premios. Se conserva la **clave** del objeto, no su URL firmada
temporal. SAM configura caducidad de un día para `instagram-qr/` y de siete
para `empareja2/staged/` y objetos `games/staged/` etiquetados `staged=true`.
La [limpieza de catálogo](../../src/catalog_maintenance/lambda_function.py)
es un proceso distinto. Las credenciales de proveedores se gestionan fuera
de los perfiles, mediante Secrets Manager o Parameter Store según la configuración.

**Ejercicio.** El jugador 7 recupera su sesión tras editarse el escenario.
¿Qué tres datos necesitas para explicar la partida original?

**Resultado esperado.** `gameId` y `playerId` localizan la participación;
`type.CROSS.attempt.configSnapshot` indica las reglas de ese intento. Leer
solo la configuración actual del evento daría una explicación incorrecta.
