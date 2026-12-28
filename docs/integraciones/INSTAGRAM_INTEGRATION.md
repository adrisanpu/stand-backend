# Integración con Instagram (Meta Unified Login)

[Índice](../README.md) · [Organizador](../api/organizador.md) · [Participante](../api/participante.md) · [Webhooks](../api/servicios.md)

**Tres pasos distintos:** el organizador conecta una cuenta, el participante
vincula su identidad y el backend comprueba la condición de seguimiento.
Conectar una cuenta no concede premios ni prueba que se haya enviado un DM.

Integración ligera de Instagram para Playstand que permite a cada administrador conectar **una cuenta profesional de Instagram** (Business o Creator), exigir seguimiento verificado en reglas de premio (`STACK`, `BASKET`, `DRIVE`, `CROSS`) y consultar analíticas de crecimiento por evento.

> **Alcance implementado**: conexión de cuenta, requisito opcional de seguimiento en premios, consulta de `is_user_follow_business` vía `ig.me` + webhook firmado y analíticas por evento (variación neta de la cuenta separada de participantes verificados). La compatibilidad real con la cuenta y los permisos de Meta requiere la validación de la sección 4. Meta Ads, campañas de marketing y enriquecimiento de CRM quedan fuera de esta fase.

---

## 1. Requisitos previos en Meta for Developers

1. Crea o configura una **Meta App** con **Instagram API** y **Meta Unified Login** (sin requerir Facebook Page).
2. Crea una **Login Configuration (`config_id`)** solicitando:
   - `instagram_basic`
   - `instagram_manage_messages`
   - `business_management` si se utiliza la API de gestión de tokens del usuario de sistema.
3. Configura el **Redirect URI** exacto en Meta App Settings apuntando a la pantalla de Integraciones del admin:
   - Ejemplo: `https://<tu-dominio>/admin/integrations`
4. Configura el **Webhook de Instagram** en Meta App:
   - **Callback URL**: `<WebhooksApiUrl>/webhook/instagram`
   - **Verify Token**: el mismo valor de `webhookVerifyToken` guardado en AWS Secrets Manager / SSM.
   - **Subscribed fields**: `messages`, `messaging_postbacks`, `messaging_referral`.

Para clientes externos, Meta exige Advanced Access a los permisos necesarios y
la aplicación en modo Live. El propietario debe habilitar el acceso a mensajes.
Los enlaces `ig.me` no están soportados en Instagram Web; para recibir el
`ref` en conversaciones nuevas, Meta indica configurar icebreakers. El acceso
al perfil del participante requiere su interacción y consentimiento.

Meta documenta mensajería con Unified Login y un token SUAT, pero las guías
de `ig.me` publican dos formatos distintos (`ig.me/<username>` y
`ig.me/m/<username>`). Usamos el segundo, documentado para mensajería,
porque el primero puede abrir el inicio en vez del chat. El envío por chat es opcional y está
desactivado de forma predeterminada hasta completar la prueba de la sección 5.

Para automatizar el chat, Meta exige una vía de atención humana. La alternativa
elegida es la bandeja de Meta; el enrutamiento documentado requiere una página
de Facebook vinculada. Está pendiente confirmar su compatibilidad con Unified
Login y el SUAT actual: la documentación de migración indica que el protocolo
Handover no está soportado, mientras que la de enrutamiento describe su
sustituto. No se debe suponer que ambos son equivalentes en esta configuración.

Fuentes oficiales: [Unified Login](https://developers.facebook.com/documentation/instagram-platform/instagram-api-with-unified-login),
[permisos](https://developers.facebook.com/documentation/instagram-platform/instagram-api-with-unified-login/permissions),
[campos de webhook](https://developers.facebook.com/documentation/instagram-platform/webhooks/fields),
[perfil](https://developers.facebook.com/documentation/business-messaging/instagram-messaging/features/user-profile),
[enlaces ig.me](https://developers.facebook.com/documentation/business-messaging/instagram-messaging/features/ig-me-links)
[formato alternativo](https://developers.facebook.com/documentation/instagram-platform/instagram-api-with-instagram-login/messaging-api/ig-me),
[migración a Unified Login](https://developers.facebook.com/documentation/instagram-platform/instagram-api-with-instagram-login/migration-guide)
y [enrutamiento de conversaciones](https://developers.facebook.com/documentation/business-messaging/instagram-messaging/features/conversation-routing).

---

## 2. Configuración del secreto de la Meta App en AWS

Por defecto (`MetaCredentialsStore=secretsmanager`), crea un secreto llamado `stand/<stage>/meta` (o parámetro SSM SecureString `/stand/<stage>/meta` si `MetaCredentialsStore=ssm`) con el siguiente JSON:

```json
{
  "appId": "<META_APP_ID>",
  "appSecret": "<META_APP_SECRET>",
  "configId": "<UNIFIED_LOGIN_CONFIG_ID>",
  "webhookVerifyToken": "<RANDOM_VERIFY_TOKEN>",
  "redirectUri": "https://<tu-dominio>/admin/integrations"
}
```

Los tokens de usuario de sistema (SUAT) por administrador se guardan automáticamente por separado en:
- Secrets Manager: `stand/<stage>/instagram/<ownerUserId>/<suffix>` (cuando `InstagramCredentialsStore=secretsmanager`, valor por defecto), o
- SSM SecureString: `/stand/<stage>/instagram/<ownerUserId>/<suffix>` (cuando `InstagramCredentialsStore=ssm`).

Los tokens nunca se persisten en DynamoDB ni se devuelven en respuestas HTTP.

---

## 3. Endpoints principales

### Admin (`GameApi`, Cognito JWT)
- `GET /v2/instagram` — Estado de la conexión de Instagram del administrador.
- `POST /v2/instagram/connect` (`{}`) — Inicia Meta Unified Login y devuelve `authorizeUrl` con `state` CSRF de un solo uso (TTL 10 min).
- `POST /v2/instagram/connect` (`{ code, state }`) — Completa OAuth, guarda SUAT en Secrets Manager/SSM y suscribe webhooks. Si hay más de una cuenta asignada, deja estado `pending_selection`.
- `PUT /v2/instagram` (`{ igAccountId }`) — Selecciona la cuenta profesional activa cuando hay varias asignadas.
- `DELETE /v2/instagram` — Desconecta la cuenta y elimina el secreto almacenado.
- `GET /v2/events/{id}/instagram/analytics` — Analíticas del evento: seguidores iniciales, actuales/finales y variación neta de la cuenta separados de los participantes seguidores verificados.

### Participante (`GameApi`, `Authorization: Bearer <playerToken>`)
- `POST /v2/public/events/{id}/me/instagram/link` — Genera/reutiliza el enlace `https://ig.me/m/<username>?ref=<opaque_ref>`.
- `POST /v2/public/events/{id}/me/instagram/check` — Verifica y libera premios del flujo web. No desbloquea premios que exigen PREMIO por DM.

### Webhook (`WebhooksApi`)
- `GET /webhook/instagram` — Validación del `hub.challenge` de Meta.
- `POST /webhook/instagram` — Valida `X-Hub-Signature-256` (HMAC SHA-256 con `appSecret` sobre el cuerpo en crudo), asocia el `IGSID` al participante (unicidad por evento) y consulta `is_user_follow_business`.

---

## 4. Validación manual obligatoria tras aprovisionar credenciales de Meta

Las reglas con `requireInstagramFollow` reservan el premio y su stock al cumplir
la condición del juego, con estado `instagram_required`. No consultan Meta al
terminar la partida ni descartan al jugador por no seguir todavía la cuenta.
El premio reservado no tiene token de canje ni trabajo de envío de email/Kivly.
El aviso se muestra solo al reclamar un premio pendiente, no antes de jugar.
Después de verificar el seguimiento en el servidor, se restaura el estado de
entrega y se encola el trabajo correspondiente sin volver a consumir stock.
Repetir la comprobación no duplica premios ni envíos. Una incidencia de Meta o
un seguimiento no confirmado deja el premio reservado para reintentar.
Este flujo se aplica a nuevas adjudicaciones; no reconstruye adjudicaciones
históricas registradas como `not_eligible`.

Para probar la comprobación web con `StackInstagramDmEnabled=false`:
1. Conectar una cuenta profesional de Instagram desde **Admin > Integraciones** y verificar que `webhookSubscribed` quede activo.
2. En un evento `STACK`/`BASKET`/`DRIVE`/`CROSS`, activar **Exigir seguir en Instagram** en una regla de premio y comprobar que se captura `initialFollowersCount`.
3. Completar la condición de premio sin seguir la cuenta y confirmar que el premio queda reservado. Desde «Tus premios» en el móvil, abrir `https://ig.me/m/<username>?ref=<ref>`, enviar un mensaje **sin seguir** la cuenta y confirmar:
   - El webhook devuelve `200`, la llamada Graph API devuelve `is_user_follow_business: false` y el participante figura como `not_following`, pero conserva el premio reservado sin QR ni envío.
4. Seguir la cuenta desde Instagram, pulsar **Ya lo sigo · Comprobar** y confirmar que cambia a `following` y se habilita la entrega sin descontar stock de nuevo.
5. Intentar reutilizar la misma cuenta de Instagram con un segundo participante en el mismo evento y confirmar estado `conflict`.
6. Cerrar el evento y revisar **Admin > Analíticas** para confirmar seguidores iniciales, finales, variación neta y participantes verificados por separado.

## 5. Entrega por Instagram DM

`StackInstagramDmEnabled` está desactivado por defecto. Cuando está activo y la
cuenta está conectada y suscrita al webhook, el organizador puede seleccionar
Instagram como canal global para los nuevos premios de todos los juegos. Los
premios ya adjudicados mantienen su canal. Los premios Instagram quedan reservados
hasta recibir **PREMIO** (sin distinguir mayúsculas y con espacios exteriores opcionales).
No se solicita el usuario de Instagram en el formulario. La referencia vincula
al participante del evento, no a un contacto nuevo en un CRM externo. Los premios
Kivly envían el enlace de cartera por DM solo después de confirmar la concesión.

El webhook firmado empareja `ref` y mensaje por cuenta profesional, remitente
y marcas de tiempo, con un margen de 10 minutos y sin guardar el texto del chat.
El trabajo `instagram_claim` de la Lambda de premios se identifica por el
mensaje; la recuperación programada permite hasta tres intentos dentro de la
ventana de mensajería. Solo un `true` de Meta habilita el premio. Con `false`
se envía «Ya sigo», vinculado al remitente y a los premios de la solicitud.
Un error de Meta no es un `false`. El usuario puede volver a abrir el enlace y
enviar PREMIO. Las condiciones pendientes del formulario siguen vigentes.

Tras verificar, antes de cada QR se envía una felicitación con el nombre del
premio y la indicación de mostrar el código al personal del evento. Si falla
ese mensaje, se registra `instagram_prize_message_failed` y se intenta enviar
la imagen igualmente. La imagen para Meta es privada, con URL
firmada de 5 minutos y regla de caducidad en S3 de un día. `instagramDmState`
distingue `pending`, `accepted` (no implica lectura), `failed`, `uncertain`,
`expired` y `resolution_failed` (premio no preparado para envío). Un fallo técnico de envío, incluido un resultado incierto, habilita
el respaldo web sin reenviar automáticamente. No seguir la cuenta ni un fallo de
verificación habilitan el respaldo. La caducidad de la ventana sin intento de
envío requiere atención del equipo. Solo el escaneo válido cambia el premio a `delivered`.

**Activación en dev**: configurar `StackInstagramDmEnabled=true` en el despliegue
autorizado y usar participantes autorizados en las pruebas.
Confirmar cuenta, permisos, acceso a mensajes, atención humana y suscripción
del webhook antes de activar. En la app móvil probar chat nuevo y existente,
un seguidor previo y otro nuevo, el botón tras seguir, mensajes ajenos sin
respuesta, QR web de respaldo y rechazo del segundo canje. Comprobar también
el bloqueo por cuenta repetida y el circuito de un premio Kivly mixto.
Revisar `instagram_claim_finished`, `instagram_claim_error` e
`instagram_qr_send_failed` sin registrar mensajes, tokens ni enlaces.
No activar en producción sin esa verificación. Desactivar la capacidad pausa los
premios Instagram pendientes; no los convierte automáticamente a entrega web.
