# Tieline · Hoja de ruta

Tieline es un protocolo de comunicación local para herramientas y agentes de IA.
El objetivo es poder empezar una tarea con un agente, interrumpir el servicio,
retomarla con otro proveedor y revisar los cambios antes de integrarlos.

Estas versiones son hitos propuestos, sin fechas de publicación comprometidas.

| Hito | Entrega | Criterio de aceptación |
| --- | --- | --- |
| 0.3 | Compatibilidad y fiabilidad | Clientes en Rust, Python y TypeScript pasan pruebas comunes de permisos, reconexión y recuperación. Se publican pruebas de carga reproducibles. |
| 0.4 | Registro incremental y cola de tareas | Al caducar un intento, otro agente puede reclamar la tarea. El primer agente pierde el derecho a cerrarla. Un reinicio conserva dependencias, prioridades y reintentos. |
| 0.5 | Buzón y activación | Un mensaje activa un cliente compatible. Si falla la entrega se reintenta y se conserva el mensaje para su revisión. |
| 0.6 | Contexto portátil | Otro agente importa objetivos, decisiones y pendientes con un presupuesto de contexto y sin heredar credenciales ni permisos. |
| 0.7 | Registro de actividad | Se puede reconstruir quién hizo qué, cuánto tardó, qué operación originó cada cambio y dónde se bloqueó el trabajo. |
| 0.8 | Cambios de código aislados | Varios agentes trabajan en copias independientes. El responsable revisa, prueba, acepta o descarta cada propuesta por separado. |
| 1.0 | Contrato estable | Una implementación independiente puede verificar su compatibilidad mediante una especificación versionada y pruebas públicas de conformidad. |

## Principios

- Mantener pequeño el transporte y habilitar la coordinación por separado.
- Conservar localmente el estado y limitar el acceso por identidad y sesión.
- Medir latencia, recuperación, tamaño de mensajes y consumo de contexto.
- Mantener la aprobación humana para integrar cambios cuando así lo exija el proyecto.

## Límites

La activación requiere un adaptador en el cliente. Las reservas de archivos
requieren cooperación de los editores. Cada modelo puede calcular los tokens
de manera distinta. Una copia de trabajo aislada de Git no es un entorno de
ejecución seguro para código desconocido.
