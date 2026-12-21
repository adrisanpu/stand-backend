# 04 · De la puntuación al premio

[Índice](../README.md) · Anterior: [Registro y juego](03-partida.md) · [API](../api/README.md)

**Objetivo.** Distinguir la posición al terminar, el resultado final, la
adjudicación de una unidad y su entrega. Usaremos el mismo evento `ABC123`.

## 1. Tres respuestas diferentes a «¿en qué puesto estoy?»

| Momento | Fuente | Interpretación |
| --- | --- | --- |
| En vivo | Índice `leaderboard` de `players` | Vista provisional. Una escritura reciente puede faltar y la posición fuera del grupo mostrado puede ser `null`. |
| Al terminar el intento | Lectura consistente de los participantes para `top_finish` | La posición se evalúa en ese momento. No se recalcula esa regla al cerrar. |
| Al cerrar | Resultado publicado en `leaderboards` para el ciclo | `top_final` aplica el orden consolidado, no el último listado visto en pantalla. |

[El comparador](../../layers/stand_common/python/stand_common/leaderboard.py)
ordena T1MER de menor a mayor puntuación y desempata por ID. Para los
juegos por intento ordena de mayor a menor puntuación, después por hora de
finalización y por ID. Un intento sin terminar no ocupa posición.

**Ejemplo.** El jugador 7 termina CROSS con 125 m y es primero. Después, el
jugador 8 alcanza 140 m. El 7 pudo cumplir `top_finish` para el primer puesto
y no cumplir `top_final` para ese mismo puesto. No hay contradicción.

## 2. Por qué el cierre devuelve 202

```mermaid
sequenceDiagram
    participant O as Organizador
    participant A as operator_api
    participant D as DynamoDB
    participant W as reward_worker
    O->>A: POST events/ABC123/close
    A->>D: Bloquear nuevas altas y guardar ciclo y tarea
    A-->>O: 202 con operationId
    A-->>W: Solicitar ejecución si está habilitada
    W->>D: Comprobar plazos y resultados
    W->>D: Publicar clasificación si procede y procesar reparto
    O->>A: GET events/ABC123/operations/{operationId}
    A-->>O: pending, failed o completed
```

Las rutas del dibujo son relativas a `/v2/`. En un cierre nuevo, `closeCycle`
identifica la operación. `isActive: false` impide nuevos inicios incluso si
`lifecycleState` todavía es `closing`. El [proceso de cierre](../../layers/stand_common/python/stand_common/game_lifecycle.py)
respeta las ventanas que correspondan a intentos ya abiertos. En un cierre
programado, [auto_close](../../layers/stand_common/python/stand_common/auto_close.py)
distingue el límite de inicio del de finalización.

- `pending`: consultar la misma operación más adelante.
- `failed`: revisar `retryScheduled` y el problema antes de repetir acciones.
- `completed`: terminó el cierre del evento. **No** confirma la entrega del proveedor.

**Archivar no es borrar.** El archivo conserva el evento y puede pausar
trabajo pendiente. Desarchivar lo deja inactivo; reabrir es otra operación.
El [borrado definitivo](../../layers/stand_common/python/stand_common/game_deletion.py)
exige un evento archivado e inactivo y comprueba requisitos adicionales.

## 3. Del catálogo a la recogida

Una **definición** describe el premio. Una **regla** indica cuándo se opta
a él. Una **adjudicación** identifica una unidad concreta para una persona.
Un **movimiento** refleja el efecto en inventario. Por eso un catálogo con
un solo premio puede producir muchas adjudicaciones.

Ejemplo ficticio de una unidad Stand, con solo los campos relevantes:

```json
{
  "gameId": "ABC123",
  "id": "award_demo",
  "playerId": 7,
  "condition": "top_finish",
  "prize": {"id": "p1", "source": "stand", "name": "Camiseta"},
  "state": "available",
  "emailState": "accepted"
}
```

| Registro | Qué significa | Qué no demuestra |
| --- | --- | --- |
| Stand `available` → `delivered` | La unidad está disponible; tras el canje queda registrada como entregada. | Que el correo haya llegado. |
| Kivly `queued` → `sending` → `confirmed` | Se preparó la solicitud, se inició el envío y el proveedor confirmó la asignación. | Que se haya consumido la recompensa en el local. |
| `instagram_required` o `connection_required` | Falta una condición de seguimiento o conexión. | Que se pueda mostrar como premio confirmado. |
| `emailState: accepted` | SES aceptó el aviso. | Que el destinatario lo haya leído o recogido el premio. |
| `reconciliation_required` | El efecto externo es incierto; hay que contrastarlo antes de reenviar. | Que el intento haya fallado sin producir efecto. |

Una condición puede conceder varias unidades. Para contarlas, identifica
cada adjudicación por su ID y consulta su estado, no el número de correos
ni el texto de un resultado. Véanse [reglas y canje](../../layers/stand_common/python/stand_common/rewards.py),
[inventario](../../layers/stand_common/python/stand_common/prize_inventory.py)
y [registro de adjudicaciones](../../layers/stand_common/python/stand_common/reward_data.py).

## 4. Si el navegador se cierra

El trabajo pendiente se escribe en DynamoDB. Después se intenta avisar a
la función de fondo. Si el aviso no llega, la fila permite recuperarlo sin
depender del navegador. Un bloqueo temporal evita procesar simultáneamente
el mismo trabajo. No garantiza que una respuesta externa se reciba siempre.

| Función | Trabajo | Frecuencia de recuperación en SAM |
| --- | --- | --- |
| [reward_worker](../../src/reward_worker/lambda_function.py) | Cierre, reparto, entrega, avisos y solicitudes de Instagram. | Cada minuto. |
| [kivly_registration_worker](../../src/kivly_registration_worker/lambda_function.py) | Continuar la resolución de identidades pendientes del club. | Cada minuto. |
| [catalog_maintenance](../../src/catalog_maintenance/lambda_function.py) | Limpiar imágenes de EMPAREJA2 sin referencia; no participa en el reparto. | Diaria. |

Estas programaciones dependen de `EnableWorkers` en [SAM](../../template.yaml),
que por defecto es `false`. La frecuencia no promete un plazo de entrega.
No actives procesos para hacer esta práctica.

**Ejercicio.** La consulta del cierre devuelve `completed` y el registro del
ejemplo muestra `available` y `accepted`. ¿Hay que enviar otra camiseta?

**Resultado esperado.** No. La unidad ya está asignada y el correo fue
aceptado. Su recogida aún no consta. La siguiente consulta útil es la del
estado de esa adjudicación, no otro reparto ni otro correo.
