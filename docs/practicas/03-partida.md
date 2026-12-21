# 03 · Del registro a la partida

[Índice](../README.md) · Anterior: [Datos](02-datos.md) · Siguiente: [Clasificación y premios](04-premios.md)

**Objetivo.** Explicar cómo una persona puede cerrar el navegador, volver al
evento y recuperar su progreso sin ocupar otra plaza ni repetir el intento.

## 1. Identidad, sesión e intento

Imagina que el jugador 7 abre el enlace del evento `ABC123`. Hay tres pasos
que a menudo se confunden:

| Paso | Qué acredita | Qué no acredita |
| --- | --- | --- |
| Verificar el correo | Se ha respondido al desafío enviado a ese buzón. | Que se cumplan todos los requisitos del evento. |
| Abrir sesión | El backend reconoce una participación y emite un `playerToken`. | Que el juego ya haya empezado. |
| Iniciar un intento | En juegos por intento, `attemptId` identifica la partida iniciada con unas reglas concretas. | Que se haya guardado una puntuación. |

```mermaid
sequenceDiagram
    participant M as Móvil
    participant A as participant_api
    participant D as DynamoDB
    participant S as SES
    M->>A: GET evento público
    A-->>M: Juego, formulario y requisitos
    M->>A: POST email/request
    A->>D: Reservar desafío y límites
    A->>S: Enviar código al correo
    A-->>M: challengeId y plazos
    M->>A: POST sessions con challengeId y código
    A->>D: Comprobar desafío e identidad del evento
    opt Club obligatorio
        A->>A: Exigir membresía confirmada antes de continuar
    end
    alt Ya estaba inscrito
        A->>D: Recuperar la participación
    else Alta nueva
        A->>D: Confirmar plaza, identidad, código y jugador juntos
    end
    A-->>M: playerToken, assignment y alreadyJoined
    M->>A: GET me con sesión Bearer
    A-->>M: Estado actual del jugador
```

El diagrama representa el camino de éxito. Las rutas abreviadas cuelgan de
`/v2/public/events/{eventId}`. Consulta [la ficha del participante](../api/participante.md)
para ver cuerpos, errores y variantes.

**Al volver.** Con sesión válida se consulta `me`. Si hace falta verificar
otra vez, `mode: "resume"` puede devolver `detailsRequired: true` antes
de enviar el código. El cliente pide los campos indicados, no reconstruye el
perfil por su cuenta. El código recibido por correo no es el `validationCode`
que algunos juegos usan para relacionar participantes.

**Con club.** STACK y CROSS pueden exigir consentimiento, teléfono e identidad
de [Kivly](../integraciones/KIVLY_INTEGRATION.md). Una resolución pendiente
(`503 KivlyRegistrationPending`) no concede acceso. Si hace falta revisión
(`409 KivlyIdentityReviewRequired`), el organizador debe resolverla. No se
debe crear una segunda persona para sortear ese estado.

**Con cuestionario.** El [formulario](../../layers/stand_common/python/stand_common/game_forms.py)
puede condicionar un paso concreto: tras el registro, después de jugar, antes
del premio o para optar al sorteo. Guardar las respuestas no equivale a jugar.

## 2. Qué cambia entre juegos

El [registro de plugins](../../layers/stand_common/python/stand_common/game_runtime/registry.py)
asocia cada tipo con sus reglas. El [contrato `Game`](../../layers/stand_common/python/stand_common/game_runtime/contracts.py)
separa acciones del participante y del organizador. En los juegos por intento,
la *evidencia* son los datos que el servidor usa para aceptar un resultado.
No todos se validan de la misma manera.

| Juego | Configuración y progreso | Qué comprueba el servidor |
| --- | --- | --- |
| [EMPAREJA2](../../layers/stand_common/python/stand_common/games/empareja2) | `numPairs`, `maxValidations`; personaje asignado y pareja. | Relación entre los personajes y validez de los códigos. |
| [LETRAS](../../layers/stand_common/python/stand_common/games/letras) | `objectiveWord`, colores; `letter` del jugador y posiciones de la palabra. | El móvil reúne códigos con `play`. La validación del organizador es otra acción. |
| [IMPOSTOR](../../layers/stand_common/python/stand_common/games/impostor) | `maxPlayers` (3–25), `words`; rondas, turnos y votos. | El organizador dirige la ronda. La vista personal solo revela la palabra a quien corresponde. |
| [RULETA](../../layers/stand_common/python/stand_common/games/ruleta) | `panels[]`, `prizeReservations` y `result`. | Resuelve y persiste el giro. `count` es un peso de probabilidad, no unidades de inventario. |
| [T1MER](../../layers/stand_common/python/stand_common/games/t1mer) | `timer`, `score`, `scoreUpdatedAt`. | Procesa la marca y la puntuación; en la clasificación gana el menor `score`. |
| [STACK](../../layers/stand_common/python/stand_common/games/stack) | Velocidades, tolerancia y aspecto; `placements[]` con `axis`, `offset`, `perfect`. | Reconstruye la geometría, comprueba el orden y calcula cuántas piezas puntúan. |
| [BASKET](BASKET.md) | Duración, vuelo y pausa; `shots[]` con `atMs`, `vx`, `vy`, `vz`. | Comprueba la cadencia y simula los tiros. El último vuelo puede acabar después del reloj. |
| [DRIVE](../../layers/stand_common/python/stand_common/games/drive) | Distancia en metros. Motivos: `collision`, `offroad` o `interrupted`. | Acepta enteros de 0 a 1 000 000; si falta el motivo usa `collision`. No simula el recorrido. |
| [CROSS](../../layers/stand_common/python/stand_common/games/cross) | `character` y `scenario` independientes; distancia en el mismo rango que DRIVE. | Exige `collision`, `lag` o `interrupted`. Conserva la configuración inicial y no simula el recorrido. |

## 3. Práctica: se pierde la respuesta del servidor

Para CROSS, el jugador ya tiene sesión. Los cuerpos de las dos peticiones
son, en orden:

**Inicio** · `POST /v2/public/events/ABC123/me/attempts`

```json
{"attemptId":"intento-7"}
```

**Final** · `POST /v2/public/events/ABC123/me/attempts/intento-7/finish`

```json
{"distance":125,"reason":"collision"}
```

La conexión se corta justo después del segundo envío. ¿Qué harías al volver?

**Resultado esperado.** Leer `me` y consultar `assignment.attempt`. Si el
intento ya figura como `finished`, recuperar el resultado. Si sigue abierto
y el plazo lo permite, reenviar el mismo final con el mismo identificador.
Un final ya guardado con 125 metros no se sustituye por otro de 130:
el [módulo de distancia](../../layers/stand_common/python/stand_common/game_runtime/distance.py)
devuelve `AttemptConflict`. Una sesión nueva no reinicia la partida.

**Para seguir el código:** [registro](../../src/participant_api/participant_api/registration_api.py)
→ [alta o recuperación](../../layers/stand_common/python/stand_common/game_runtime/enrollment.py)
→ [juego móvil](../../src/participant_api/participant_api/gameplay.py)
→ [casos de CROSS](../../tests/test_cross.py).
