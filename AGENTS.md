# AGENTS — Protocolo de memoria para este repositorio

Este proyecto usa un sistema de memoria basado en Markdown, sin dependencias externas.
Toda la información vive en `.agent-memory/`, dentro de este repositorio.

## Archivos

- `.agent-memory/STATE.md` — proyecto activo, fase, ID de la tarea actual, avances, bloqueos y siguiente acción concreta. **Es el punto de entrada.**
- `.agent-memory/TASKS.md` — plan del proyecto por fases, tareas y subtareas con IDs únicos y casillas de progreso.
- `.agent-memory/MEMORY.md` — conocimientos, decisiones y aprendizajes verificados y reutilizables.

## Protocolo

1. **Antes de trabajar:** leer `.agent-memory/STATE.md`, después `.agent-memory/TASKS.md` y, por último, las secciones relevantes de `.agent-memory/MEMORY.md`.
2. **Durante el trabajo:** mantener `STATE.md` y `TASKS.md` sincronizados. `STATE.md` debe tener siempre un ID de tarea vigente que exista en `TASKS.md`.
3. **Al finalizar:** actualizar el progreso en `TASKS.md` y `STATE.md`. Guardar en `MEMORY.md` únicamente conocimientos importantes y verificados (qué se comprobó, con qué comando y cuándo).
4. **No marcar tareas como completadas sin comprobarlas.** Si no se puede verificar, dejar la casilla vacía y documentar el bloqueo en `STATE.md`.
5. **Convención de IDs:** `H#` para hitos, `F#-NN` para tareas y `F#-NN.N` para subtareas. Los IDs son únicos y no se reutilizan.
6. **Siguiente acción:** `STATE.md` debe terminar siempre con una acción concreta y ejecutable, no con una intención genérica.
7. **Ámbito:** la memoria de este proyecto es solo `.agent-memory/`. No modificar la memoria de otros proyectos (por ejemplo `pln/proyecto/.agent-memory/`) ni su `AGENTS.md`.
8. **Código funcional:** este sistema es solo documentación. No alterar scripts, datos ni dependencias salvo petición explícita.

`.agent-memory/` está excluido de git: la memoria es local y no se versiona.
