# Stand · Guía técnica del backend

**Para explicar el proyecto**, sigue las cuatro prácticas en orden. **Para
consultar una petición**, abre la [referencia de API](api/README.md).
**Para preparar una tarea con un modelo**, usa el [índice de desarrollo](modelos/README.md).

Stand organiza eventos. El organizador configura un juego; cada participante
se registra y juega desde el móvil. El backend guarda resultados y decide qué
premios corresponden. La entrega puede terminar después de salir de la partida.

## Prácticas de lectura

Seguiremos el evento ficticio `ABC123` sin conectarnos a AWS. En cada práctica
hay un objetivo, un caso para razonar y un resultado con el que comparar tu respuesta.

| Práctica | Pregunta que podrás responder |
| --- | --- |
| [01 · Arquitectura](practicas/01-arquitectura.md) | ¿Qué ocurre entre pulsar «Guardar» y escribir en la base de datos? |
| [02 · Datos](practicas/02-datos.md) | ¿Dónde están las reglas, la partida de cada jugador y los resultados? |
| [03 · Registro y juego](practicas/03-partida.md) | ¿Cómo reconoce el sistema a quien vuelve y qué cambia entre los nueve juegos? |
| [04 · Clasificación y premios](practicas/04-premios.md) | ¿Por qué cerrar el evento no significa que todos hayan recibido su premio? |

**Caso adicional:** [BASKET, un lanzamiento sobre la bocina](practicas/BASKET.md).

## Referencia por tema

| Necesidad | Documentos |
| --- | --- |
| Consultar rutas y ejemplos HTTP | [Organizador](api/organizador.md) · [Participante](api/participante.md) · [Cuenta, medios, formularios, sorteos, pagos y webhooks](api/servicios.md) |
| Entender un proveedor | [Correo SES](integraciones/EMAIL_SETUP.md) · [Instagram](integraciones/INSTAGRAM_INTEGRATION.md) · [Conexión Kivly](integraciones/KIVLY_CONNECTION.md) · [Registro y premios Kivly](integraciones/KIVLY_INTEGRATION.md) |
| Operar el proyecto | [Entorno](operacion/DEV_ENVIRONMENT.md) · [Ramas y CI/CD](operacion/DEVELOPMENT_WORKFLOW.md) · [Migración y reversión](operacion/MIGRATION_V2.md) |
| Trabajar con un asistente | [Fuentes y pruebas por tarea](modelos/README.md) · [Configuración de Copilot](modelos/COPILOT.md) |

## Glosario de bolsillo

| Término | En Stand |
| --- | --- |
| Evento / tipo de juego | `ABC123` identifica una instancia; `CROSS` identifica sus reglas. Dos eventos pueden usar el mismo juego. |
| Organizador / participante / cliente | Una cuenta es propietaria de eventos. Una participación pertenece a un evento. El perfil de cliente agrupa participaciones para un mismo organizador. |
| Endpoint / contrato | Método y ruta HTTP, y las reglas de acceso, entrada, salida y error de esa operación. |
| Revisión / instantánea | La revisión detecta si otro editor cambió un dato. La instantánea conserva el valor que regía al iniciar un intento. |
| Idempotencia | Repetir **la misma operación** no debe crear otro efecto. La identidad del reintento depende de la ruta. |
| Worker / webhook | El primero procesa trabajo pendiente. El segundo recibe avisos HTTP de otro sistema, como Stripe. |
| Adjudicación / canje | Asignar una unidad a alguien y registrar su recogida son hechos distintos. |

## Alcance y mantenimiento

Estas páginas describen el código local, no certifican el estado de `dev` ni
producción. Los detalles operativos y de proveedores conservan algunos anexos
en inglés. [PROJECT_REFERENCE.md](../PROJECT_REFERENCE.md) es **histórico**:
no uses sus rutas v1 como contrato vigente.

Al añadir un tema, enlázalo aquí. Para una práctica incluye objetivo, ejemplo
ficticio, resultado esperado y enlaces al código. Si cambia un contrato, actualiza
la ficha de API y su práctica asociada en lugar de copiar el contrato en varias guías.
