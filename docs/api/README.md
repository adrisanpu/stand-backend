# API · Cómo encontrar una operación

[Guía técnica](../README.md) · [Mapa de funciones](../practicas/01-arquitectura.md) · [Datos](../practicas/02-datos.md)

Una operación es un **método + una ruta**. Por ejemplo, leer y editar la misma
configuración son dos operaciones. El inventario de [SAM](../../template.yaml)
incluye **91 operaciones** contando el preflight `OPTIONS` y las rutas de
compatibilidad. Un parámetro como `{action}` cuenta una vez por método,
no una vez por cada posible acción.

| Ficha | Operaciones | Qué buscar |
| --- | ---: | --- |
| [Organizador](organizador.md) | 55 | Eventos y configuración, inicio, formularios, moderación, clientes, catálogos, premios e integraciones. |
| [Participante](participante.md) | 21 | Información pública, inscripción, sesión, juego, foto, ranking, premios y canje. |
| [Servicios y webhooks](servicios.md) | 15 | Cuenta, medios, cuestionarios, sorteos, checkout, Stripe, Instagram y CORS. |

### Accesos directos

| Tema | Ir a la sección |
| --- | --- |
| Preparar un evento | [Ciclo de vida](organizador.md#eventos-y-ciclo-de-vida) · [Configuración y presentación](organizador.md#configuración-y-presentación) · [Medios](servicios.md#biblioteca-multimedia-y-apariencia) |
| Participar | [Verificar correo](participante.md#2-verificar-el-correo-y-abrir-sesión) · [Acciones](participante.md#4-jugar--bearer) · [Intentos](participante.md#5-intento-único-stack-basket-drive-y-cross--bearer) |
| Gestionar participantes | [Clientes y partida](organizador.md#participantes-clientes-y-partida) · [Cuestionarios y sorteos](servicios.md#cuestionarios-y-sorteos-del-propietario) |
| Repartir premios | [Inventario](organizador.md#premios-compartidos-e-inventario) · [Reglas del evento](organizador.md#premios-de-un-evento) · [Entrega y pases](participante.md#6-premios-entrega-y-pases) |
| Conectar servicios | [Kivly](organizador.md#kivly-cuenta-premios-externos-y-revisión) · [Instagram](organizador.md#instagram-acceso-y-métricas) · [Webhook de Instagram](servicios.md#notificaciones-de-instagram) · [Stripe](servicios.md#pago-y-confirmación-de-stripe) |

## Cómo leer las fichas

1. **Elige la base.** `GameApiUrl` para la aplicación, `WebhooksApiUrl` para
   avisos de proveedores. Ambas salidas de SAM incluyen el *stage* `/prod`,
   incluso en `dev`. Cambia el host por entorno; no añadas otro `/prod`.
2. **Identifica al actor.** `GameApi` usa Cognito por defecto. Una ruta con
   `Authorizer: NONE` omite ese autorizador, no necesariamente la autenticación.
   Las rutas `me` del participante requieren su propia sesión Bearer. El token
   del premio no sustituye al del jugador. Los webhooks validan al proveedor.
3. **Sustituye los marcadores.** En `GET /v2/public/events/{eventId}`, usa
   `GET /v2/public/events/ABC123`. En documentos antiguos `{id}` representa
   el mismo evento. El [adaptador HTTP](../../layers/stand_common/python/stand_common/http_api.py)
   lo convierte en `gameId`; un `gameId` contradictorio produce `EventMismatch`.
4. **Interpreta la respuesta.** Un `202` acepta trabajo pendiente. Un `200`
   de consulta puede describir una operación fallida. No asumas que todos los
   servicios devuelven la misma estructura de error.

### Ejemplo: leer sin sesión y después consultar mi partida

```http
GET /prod/v2/public/events/ABC123 HTTP/1.1
Host: api.example.invalid
```

Aquí se muestra la ruta completa con el *stage*. La primera lectura sirve para
mostrar el evento; no identifica a ningún jugador. Tras verificar el correo,
la misma persona puede solicitar `GET /v2/public/events/ABC123/me` con
`Authorization: Bearer <sesión-del-participante>`. Sin la cabecera, el
adaptador responde `401`. Ejemplo de error con identificador ficticio:

```json
{"error":"MissingPlayerToken","ok":false,"code":"MissingPlayerToken","message":"MissingPlayerToken","requestId":"ejemplo-01"}
```

## Reintentos y conflictos

| Caso | Decisión |
| --- | --- |
| Lista con `items: []` y `nextCursor` | Continuar con `cursor` y los mismos filtros. Una página vacía no implica fin. |
| `PATCH` de configuración sin revisión (`428`) o desactualizada (`412`) | Leer otra vez y comparar cambios. No forzar la escritura. |
| Respuesta perdida tras iniciar o terminar un intento | Recuperar la sesión y reutilizar el `attemptId` y, al terminar, la misma evidencia. |
| Respuesta perdida tras sortear | Conservar `Idempotency-Key` y cuerpo. Si el resultado es incierto, conciliar antes de iniciar otro sorteo. |
| Error de proveedor después de enviar una operación | Consultar su estado y el registro local. No repetir a ciegas cobros, entregas ni correos. |

**Cómo comprobar el inventario.** Las operaciones del organizador están en
`GameApi.Properties.DefinitionBody.paths`, incluidas las que reutilizan
`*OperatorRoute`. El resto aparece en `Events` de las funciones HTTP.
Contrasta ambos grupos con los handlers enlazados en cada ficha. Las tareas
programadas y las llamadas **salientes** a Kivly o Meta no son endpoints de Stand.
