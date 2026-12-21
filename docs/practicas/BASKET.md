# Caso práctico · BASKET

[Partida](03-partida.md) · [API del participante](../api/participante.md) · [Reglas](../../layers/stand_common/python/stand_common/games/basket/rules.py)

**Objetivo.** Entender por qué el móvil envía lanzamientos, no puntos.
Si el último lanzamiento ocurre en el milisegundo 29 000, el vuelo termina
en el 31 000. El servidor espera hasta ese instante para admitir el cierre:
no corta el último tiro al acabar los 30 segundos del reloj.

## Contrato de simulación

BASKET usa la API común de participantes y el worker de premios.
Su configuración `type.BASKET` es fija para la versión 1:

```json
{"configVersion":"1","durationMs":30000,"flightMs":2000,"cooldownMs":2200}
```

La consulta pública expone `basketConfig`, `basketStartSnapshot` y
`basketFinishSupported`. Con `Authorization: Bearer <playerToken>`, usa
estas rutas relativas a `/v2/public/events/{eventId}/me`:

- `POST /attempts` con `{attemptId}`. El servidor fija el inicio y devuelve
  `serverNow`, `expiresAt` y una copia inmutable `configSnapshot`.
- `POST /attempts/{attemptId}/finish` con `{shots:[...]}`. Cada lanzamiento
  contiene cuatro enteros; se admiten 14 como máximo, separados al menos 2200 ms.

| Campo | Intervalo inclusivo |
| --- | --- |
| `atMs` | 0 a 29 999 ms desde el inicio |
| `vx` | −5000 a 5000 |
| `vy` | 6000 a 10 000 |
| `vz` | −11 000 a −5000 |

La API valida los intervalos y simula cada tiro en pasos de 10 ms durante
dos segundos. La versión 1 fija la gravedad en 12, el radio del aro móvil
en 0,6 m, el margen para puntuar en 0,38 m y el tablero en `z = −3,74 m`.
Solo se guarda la puntuación calculada por el servidor.

**Comprobación.** El final técnico es `max(30000, último.atMs + 2000)`;
sin tiros, 30 000 ms. El servidor acepta el primer envío desde ese momento
hasta 120 segundos después. Repetir un resultado idéntico ya confirmado no
genera otro, incluso pasado el plazo. Cerrar el evento bloquea inicios nuevos
pero respeta la ventana de los intentos abiertos. Si expiran sin enviarse,
no entran en la clasificación ni optan a premios.

En `/v2/events/{eventId}/rewards`, BASKET admite solo inventario Stand y
condiciones `score`, `top_finish` y `top_final`. No admite sorteos ni entregas Kivly.
