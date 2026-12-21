# Desarrollo asistido · Contexto por tarea

[Guía para personas](../README.md) · [Configuración del IDE](COPILOT.md)

Este índice selecciona archivos de contexto. **No sustituye** a las
[instrucciones del repositorio](../../.github/copilot-instructions.md), las
reglas de [Python y Lambda](../../.github/instructions/python-lambda.instructions.md)
o [SAM](../../.github/instructions/sam-template.instructions.md), ni a la
[skill de desarrollo](../../.github/skills/senior-feature-dev/SKILL.md).
Esos archivos siguen en `.github` para que el IDE pueda descubrirlos.

## Selección de contexto

Lee la fila pertinente, identifica el contrato afectado y sigue el código
que realmente ejecuta la tarea. Las pruebas enlazadas son puntos de partida,
no sustitutos de comprobar las variantes que cambian.

| Tarea | Entrada y código que conviene leer | Invariante y prueba de referencia |
| --- | --- | --- |
| Cambiar una ruta o la edición de un evento | [API](../api/README.md), [SAM](../../template.yaml), [adaptador HTTP](../../layers/stand_common/python/stand_common/http_api.py), [router](../../src/operator_api/lambda_function.py) | Mantener identidad, propietario y revisión; [edición concurrente y cursores](../../tests/test_v2_contract.py). |
| Modificar Home o una miniatura | [Canvas](../../layers/stand_common/python/stand_common/home_canvas.py), [subidas](../../src/operator_api/operator_api/event_thumbnail.py) | No confundir la revisión del diseño con la de la imagen; [Home](../../tests/test_home_canvas.py), [miniaturas](../../tests/test_event_thumbnail.py). |
| Cambiar el registro o recuperar una sesión | [API pública](../api/participante.md), [registro](../../src/participant_api/participant_api/registration_api.py), [alta](../../layers/stand_common/python/stand_common/game_runtime/enrollment.py) | Repetir la confirmación no consume otra plaza; [verificación](../../tests/test_email_verification.py), [perfil](../../tests/test_registration_profile.py). |
| Añadir o modificar un juego | [Juegos](../practicas/03-partida.md), [contrato](../../layers/stand_common/python/stand_common/game_runtime/contracts.py), [registro](../../layers/stand_common/python/stand_common/game_runtime/registry.py) y plugin del tipo | Separar las acciones del jugador de las del organizador; [juego móvil](../../tests/test_mobile_gameplay.py), [capacidades](../../tests/test_game_access.py). |
| Cambiar el formulario, cuestionario o CRM | [Datos](../practicas/02-datos.md), [formulario](../../layers/stand_common/python/stand_common/game_forms.py), [índice de clientes](../../layers/stand_common/python/stand_common/client_index.py) | No perder respuestas ni cruzar propietarios; [formularios](../../tests/test_game_forms.py), [CRM](../../tests/test_client_index.py). |
| Tocar ranking, cierre o reapertura | [Flujo](../practicas/04-premios.md), [ranking](../../layers/stand_common/python/stand_common/leaderboard.py), [ciclo](../../layers/stand_common/python/stand_common/game_lifecycle.py) | Separar vista provisional y resultado del ciclo; [ranking](../../tests/test_leaderboard.py), [ciclo](../../tests/test_game_lifecycle.py). |
| Cambiar stock, adjudicación o notificación | [Premios](../../layers/stand_common/python/stand_common/rewards.py), [inventario](../../layers/stand_common/python/stand_common/prize_inventory.py), [worker](../../src/reward_worker/lambda_function.py) | No repetir unidades ni envíos inciertos; [inventario](../../tests/test_prize_inventory.py), [correo](../../tests/test_stack_reward_email.py). |
| Integrar Kivly | [Skill y contrato externo](../../.github/skills/kivly-integrations/SKILL.md), [conexión](../integraciones/KIVLY_CONNECTION.md), [registro](../integraciones/KIVLY_INTEGRATION.md) | Distinguir las capacidades por plugin y la API heredada; [identidad](../../tests/test_kivly_participation.py), [premios](../../tests/test_kivly_rewards.py). |
| Cambiar Instagram o Meta | [Skill de integración](../../.github/skills/api-integration/SKILL.md), [guía](../integraciones/INSTAGRAM_INTEGRATION.md), [webhook](../../src/instagram_webhook/lambda_function.py) | No equiparar vinculación y seguimiento; [pruebas de Instagram](../../tests/test_instagram.py). |
| Tocar Stripe, cuenta o medios | [Servicios](../api/servicios.md), [checkout](../../src/billing_checkout/lambda_function.py), [webhook](../../src/stripe_webhook/lambda_function.py) | Crear checkout no concede el plan. Revisar [deduplicación](../../tests/test_audit_recommendations.py), [perfil](../../tests/test_account_profile.py) y [medios](../../tests/test_user_media_lambda.py). |
| Cambiar infraestructura o migrar datos | [Entorno](../operacion/DEV_ENVIRONMENT.md), [migración](../operacion/MIGRATION_V2.md), [CI](../../.github/workflows/ci.yml) | Revisar retención, entorno y recuperación; [migración local](../../tests/test_migrate_v2.py), [capa](../../tests/test_common_layer_artifact.py). |

## Caso: añadir un juego

1. Crear `games/<juego>/plugin.py` en la capa compartida. Declarar un `Game`
   con versión, comandos por identidad, evidencias y solo las funciones que
   correspondan: configuración, asignación, validación, puntuación, moderación o vista.
2. Registrarlo una vez en `game_runtime/registry.py`. `game_access.py` deriva
   las familias. Reutilizar las capacidades existentes sin añadir una Lambda,
   tabla o ruta por juego. Un comando nuevo requiere contrato y autorización.
3. Coordinar el adaptador del frontend y sus recursos. Probar ambos contratos:
   reanudación, repetición, aislamiento entre jugadores y límites de cierre.

## Ejemplo de encargo acotado

> Objetivo: explicar por qué una edición de configuración devuelve `412`.
> Sigue `PATCH /v2/events/{eventId}/configuration` desde SAM hasta la escritura
> condicional. Contrasta con `test_configuration_competing_edits_commit_one_complete_patch`.
> Devuelve el contrato, el punto de conflicto y la recuperación esperada.
> Solo lectura local, sin datos reales ni llamadas a AWS.

Para otro encargo, cambia **objetivo, actor, entrada, resultado esperado y
límites**. Si falta contexto de otro repositorio, pide el contrato concreto.
No interpretes [la referencia histórica](../../PROJECT_REFERENCE.md) como
evidencia de una ruta activa ni un resultado local como prueba de despliegue.
