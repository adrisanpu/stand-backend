# Corte de Stand v1 a v2

[Índice](../README.md) · [Modelo de destino](../practicas/02-datos.md) · [Utilidad de migración](../../scripts/migrate_v2.py)

Procedimiento manual por entorno, **solo con autorización**. No hacer un
despliegue normal de v2 encima de v1: el código nuevo leería tablas vacías.
Mantener `STAND_V2_READY` sin activar en GitHub Actions y coordinar también
la publicación de Amplify, que no depende de esa variable.

## 1. Preparar sin cambiar tráfico

1. Confirmar cuenta, región, entorno, stack, parámetros, roles y consumidores.
   Guardar plantilla, artefactos, capa, frontend y configuración de v1 que
   realmente están desplegados. Inventariar tablas, TTL, objetos y versiones S3,
   integraciones, tareas en vuelo, enlaces enviados y sesiones antiguas.
   Conservar Cognito, secretos, claves HMAC y conexiones. No rotar la clave de
   sesión: también determina los identificadores de email.
2. Respaldar todas las tablas, incluidas las compartidas, y los objetos S3.
   Verificar que los respaldos se pueden restaurar. Controlar la expiración
   por TTL durante la copia y registrar qué datos ya habían expirado.
3. Generar una plantilla intermedia con la versión de `scripts/migrate_v2.py`
   de v2 y la **plantilla anterior** como entrada. Guardar la salida en UTF-8.
   Por ejemplo, desde el backend con Python 3.13:

   ```bash
   python -X utf8 scripts/migrate_v2.py --prepare-template template-v1.yaml > prepare-v2.yaml
   ```

   El comando solo genera texto. Validar y empaquetar la plantilla junto a los
   **artefactos v1** para resolver sus rutas. Revisar el change set del mismo
   stack: solo deben añadirse siete tablas con índices, PITR y retención. No
   sustituir fuentes, roles, endpoints ni funciones. Esperar a que tablas e
   índices estén activos y verificar permisos del operador de migración.
   En dev, actualizar además el stack OIDC de `infra/github-actions-oidc.yaml`
   para gestionar las dos alarmas antes de reanudar los despliegues de CI.

## 2. Congelar, copiar y comparar

Bloquear escrituras de usuarios y clientes antiguos, pausar productores, triggers,
barridos y webhooks con una estrategia de conservación y reproducción segura.
Drenar invocaciones en vuelo y conciliar respuestas inciertas con los proveedores.
Tomar el respaldo final. **`EnableWorkers=false` no bloquea el tráfico HTTP.**
Mantener el origen estable hasta completar la verificación: una lectura consistente
de cada página no constituye una instantánea global.

Inyectar `PLAYER_TOKEN_SECRET` del entorno por el canal seguro existente. No
imprimirlo ni pasarlo como argumento. Con las credenciales y región seleccionadas
explícitamente, ejecutar por separado (ejemplo para `dev`):

```bash
python scripts/migrate_v2.py --environment dev
python scripts/migrate_v2.py --environment dev --apply
python scripts/migrate_v2.py --environment dev --verify
```

- Sin opción de escritura, se comprueban todas las proyecciones y se informa de
  `expected` y `missing`. `--apply` repite esa revisión antes de insertar solo
  claves ausentes. Tras una interrupción, repetir desde la primera orden: se
  vuelve a recorrer el origen y no se sobrescriben divergencias.
- Se copian eventos, participantes, premios y registros Kivly, separando tareas y
  reconstruyendo contadores, códigos, índices y resultados de eventos inactivos.
  Los participantes cuyo evento ya no existe se copian sin índice ni evento
  reconstruido. Los códigos duplicados de eventos inactivos se reservan y su
  uso queda bloqueado hasta su conciliación manual. Se conservan sin reenvío
  los premios sin destinatario cuyo correo exige conciliación.
  La tabla de verificación **es compartida**: se añaden mappings ausentes;
  `lookupOnly` no acredita un email verificado. Las cuatro tablas fuente se
  conservan durante la migración. CRM, inventario, cuentas, catálogos y S3
  se mantienen en su sitio.
- Detenerse ante cualquier error, diferencia de tipos/contenido, identidad
  ambigua, entrega incierta o referencia inconsistente. No forzar escrituras
  ni reactivar trabajos para corregir el informe. `--verify` debe terminar
  sin faltantes. Contrastar también IDs y códigos, empates y posiciones, stock,
  movimientos, estados externos, registros pendientes, enlaces S3 y TTL con
  el respaldo. Verificar la propagación de los índices por separado.
- Si existen mappings históricos adicionales en la tabla compartida, no
  eliminarlos ni ignorar diferencias globalmente. Con el origen congelado,
  conservar sus registros exactos en un respaldo privado y cifrado.
  Tras contrastarlos con el respaldo de la tabla, se puede invocar
  `reconcile(..., shared_identity_extras=registros_por_id)` en los tres modos.
  Una clave o contenido distinto sigue bloqueando el corte; los mappings históricos
  incompatibles con el email actual siguen rechazándose al utilizarlos.

## 3. Cambiar versión

Desplegar backend v2 con `EnableWorkers=false` y frontend v2 coordinados aún en
mantenimiento. Revisar permisos, ARN de invocación, flags de escritura Kivly,
correo y DM antes de habilitar efectos externos. Comprobar con datos de prueba
aislados administración, recuperación por correo, juego móvil, sesión Bearer,
ranking, operación de cierre y canje. No usar las entregas importadas como prueba.
Actualizar o invalidar clientes antiguos y comprobar `/play/{codigo}`, las URLs
de correo, wallet y canje ya emitidas y los webhooks firmados. Si siguen en uso
enlaces a rutas retiradas, resolver su transición antes de abrir el tráfico.

Tras conciliar trabajos y autorizar la activación, establecer `EnableWorkers=true`
sin perder los demás parámetros. Comprobar los tres schedules y las invocaciones
asíncronas. Mantener ese valor en despliegues posteriores. Reabrir el tráfico,
vigilar errores, conflictos, capacidad, antigüedad de tareas y estados inciertos.
Solo entonces habilitar `STAND_V2_READY=true` para despliegues automáticos de dev.
Conservar las fuentes en solo lectura.

Las rutas de administración se declaran explícitamente en el OpenAPI de `GameApi`
y comparten un permiso de invocación limitado a esa API y al prefijo `/v2/`.
Mantener el autorizador Cognito al añadir rutas; generar un permiso por operación
puede superar el límite de tamaño de la política de Lambda.

## Retirada de las tablas v1

La plantilla v2 ya no gestiona las cuatro tablas fuente (`game-table`,
`gameplayer-table`, `stack-prizes` y `kivly-registration-table`) en ningún
entorno. No desplegar esta retirada hasta completar la migración del entorno,
confirmar la operación v2, conciliar las integraciones y verificar copias
restaurables de su estado final. Revisar el change set y las políticas de
eliminación de la plantilla ya desplegada antes de aplicarlo.

Las tablas v1 que tengan `DeletionPolicy: Retain` en el stack desplegado se
conservan físicamente al dejar de estar gestionadas: seguirán apareciendo en
DynamoDB y podrán generar costes. Las tablas ya retenidas previamente tampoco
desaparecen. Su eliminación física requiere una operación independiente y
autorizada, tras comprobar cuenta, región, entorno, copias y consumidores.
No eliminar las tablas compartidas ni las copias de seguridad. La reversión a
v1 requiere restaurar las fuentes y conciliar las escrituras posteriores de v2.

## Reversión

- **Sin nuevas escrituras:** detener v2 y volver al frontend y artefactos de v1
  con la plantilla intermedia para conservar destinos. Revisar los mappings
  añadidos en la tabla compartida contra el respaldo antes de reactivar v1;
  no interpretar `lookupOnly` como verificación. Restaurar triggers y TTL
  únicamente tras comprobar qué trabajo sigue pendiente.
- **Con escrituras, incluidas las de pruebas o workers:** volver a mantenimiento,
  drenar y respaldar ambas versiones. Comparar el delta por evento, participante,
  intento, operación, adjudicación y referencias externas. Conciliar y trasladar
  los cambios al modelo v1, incluidos inventario y estados de proveedor, antes
  de restaurar el tráfico. `--verify` detecta diferencias en las proyecciones;
  no hace copia inversa ni verifica por sí solo las tablas compartidas. No
  reproducir cobros, concesiones o correos confirmados o inciertos.
