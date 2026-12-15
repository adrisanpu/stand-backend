# Integración con Instagram (Meta Unified Login)

Integración ligera de Instagram para Playstand que permite a cada administrador conectar **una cuenta profesional de Instagram** (Business o Creator), exigir seguimiento verificado en reglas de premio (`STACK`, `BASKET`, `DRIVE`) y consultar analíticas de crecimiento por evento.

> **Alcance actual**: conexión de cuenta, requisito opcional de seguimiento en premios, verificación en vivo de `is_user_follow_business` vía `ig.me` + webhook firmado y analíticas por evento (variación neta de la cuenta separada de participantes verificados). Meta Ads, campañas de marketing y enriquecimiento de CRM quedan fuera de esta fase.

---

## 1. Requisitos previos en Meta for Developers

1. Crea o configura una **Meta App** con **Instagram API** y **Meta Unified Login** (sin requerir Facebook Page).
2. Crea una **Login Configuration (`config_id`)** solicitando:
   - `instagram_basic`
   - `instagram_manage_messages`
   - `business_management` (para leer cuentas profesionales asignadas al System User Access Token).
3. Configura el **Redirect URI** exacto en Meta App Settings apuntando a la pantalla de Integraciones del admin:
   - Ejemplo: `https://<tu-dominio>/admin/integrations`
4. Configura el **Webhook de Instagram** en Meta App:
   - **Callback URL**: `<WebhooksApiUrl>/webhook/instagram`
   - **Verify Token**: el mismo valor de `webhookVerifyToken` guardado en AWS Secrets Manager / SSM.
   - **Subscribed fields**: `messages`, `messaging_postbacks`, `messaging_referrals` (o `messaging_optins`).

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
- `GET /v1/instagram` — Estado de la conexión de Instagram del administrador.
- `POST /v1/instagram/connect` (`{}`) — Inicia Meta Unified Login y devuelve `authorizeUrl` con `state` CSRF de un solo uso (TTL 10 min).
- `POST /v1/instagram/connect` (`{ code, state }`) — Completa OAuth, guarda SUAT en Secrets Manager/SSM y suscribe webhooks. Si hay más de una cuenta asignada, deja estado `pending_selection`.
- `PUT /v1/instagram` (`{ igAccountId }`) — Selecciona la cuenta profesional activa cuando hay varias asignadas.
- `DELETE /v1/instagram` — Desconecta la cuenta y elimina el secreto almacenado.
- `GET /v1/game/instagram/analytics?gameId=<id>` — Analíticas del evento: seguidores iniciales, actuales/finales y variación neta de la cuenta separados de los participantes seguidores verificados.

### Participante (`GameApi`, `Auth: NONE`, sesión por `playerToken`)
- `POST /v1/public/instagram/link` (`{ gameId, playerToken }`) — Genera/reutiliza el enlace `https://ig.me/<username>?ref=<opaque_ref>`.
- `POST /v1/public/instagram/check` (`{ gameId, playerToken }`) — Ejecuta comprobación en vivo de `is_user_follow_business` (cooldown 5s).

### Webhook (`WebhooksApi`)
- `GET /webhook/instagram` — Validación del `hub.challenge` de Meta.
- `POST /webhook/instagram` — Valida `X-Hub-Signature-256` (HMAC SHA-256 con `appSecret` sobre el cuerpo en crudo), asocia el `IGSID` al participante (unicidad por evento) y consulta `is_user_follow_business`.

---

## 4. Validación manual obligatoria tras aprovisionar credenciales de Meta

Una vez aprovisionado `stand/<stage>/meta` y desplegado el stack:
1. Conectar una cuenta profesional de Instagram desde **Admin > Integraciones** y verificar que `webhookSubscribed` quede activo.
2. En un evento `STACK`/`BASKET`/`DRIVE`, activar **Exigir seguir en Instagram** en una regla de premio y comprobar que se captura `initialFollowersCount`.
3. Desde un móvil de prueba, abrir `https://ig.me/<username>?ref=<ref>`, enviar un mensaje **sin seguir** la cuenta y confirmar:
   - El webhook devuelve `200`, la llamada Graph API `/<IGSID>?fields=username,is_user_follow_business` con el SUAT de Meta Unified Login devuelve `is_user_follow_business: false`, y el participante figura como `not_following` (no elegible para el premio).
4. Seguir la cuenta desde Instagram, pulsar **Ya lo sigo · Comprobar** y confirmar que cambia a `following` y se adjudica el premio al completar la regla.
5. Intentar reutilizar la misma cuenta de Instagram con un segundo participante en el mismo evento y confirmar estado `conflict`.
6. Cerrar el evento y revisar **Admin > Analíticas** para confirmar seguidores iniciales, finales, variación neta y participantes verificados por separado.
