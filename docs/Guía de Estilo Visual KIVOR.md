# Guía de Estilo Visual KIVOR

Version: 1.0

Status: Active

---

# Propósito

Este documento define el lenguaje visual obligatorio para toda pantalla de KIVOR: colores, tipografía, espaciado, tamaños y los patrones de navegación (menú/submenú).

No es un documento decorativo. El criterio rector es funcional: el cliente de KIVOR es un salón de belleza, un minimarket o un almacén de barrio — personal que usa el celular de un vistazo rápido, muchas veces con las manos ocupadas o atendiendo a alguien al mismo tiempo. Todo lo definido acá prioriza que la app **funcione y se lea bien en un celular**, no que se vea sofisticada en un monitor de escritorio.

Toda pantalla nueva debe seguir esta guía. Toda pantalla existente que se modifique debe migrarse a esta guía como parte del cambio (no de forma retroactiva masiva, sino incremental, pantalla por pantalla, cada vez que se toque).

---

# Fuentes de este estándar

No se inventó desde cero. Se construyó en este orden de prioridad:

1. **Patrones ya validados dentro de KIVOR** — pantallas que ya se sienten bien en celular real (`servicios-profesional.html`, `ticket.html`) y el piloto de referencia `Ejemplo_aspecto.html`.
2. **Sistemas de diseño probados a escala masiva** — Material Design y Apple Human Interface Guidelines. Se toman sus reglas de tamaño táctil, contraste y escala tipográfica, no su identidad de marca.
3. **Lo que ya existía a medias en KIVOR** — `css/theme.css` ya definía variables de color semánticas (`--color-success`, `--color-error`, etc.) que casi ninguna página usaba. Este documento las adopta como fuente única de verdad y elimina los colores sueltos hardcodeados que existen hoy en varios CSS.

---

# 1. Principio rector: color funcional, no decorativo

Cada color tiene un significado fijo en toda la aplicación. Nunca se usa un color semántico "porque queda bien" en un lugar donde no corresponde ese significado.

| Color | Significado | Variable |
|---|---|---|
| Verde | Pagado / en stock / éxito / confirmado | `--color-success` |
| Rojo | Vencido / sin stock / error / rechazado | `--color-error` |
| Ámbar | Pendiente / por vencer / advertencia | `--color-warning` |
| Azul | Información neutra | `--color-info` |
| Ámbar marca (`--color-primary`) | Acción principal de la pantalla (un solo botón primario por vista) | `--color-primary` |

Regla práctica: si dos pantallas distintas usan el mismo color para cosas distintas (ej. rojo para "cancelar" en una y rojo para "obligatorio" en otra), se rompe la confianza del usuario en el color como señal. No se permite.

---

# 2. Colores base (ya definidos en `theme.css`, de uso obligatorio)

No se crean variables nuevas. Se usan las que ya existen en `:root` de `theme.css`:

```
--color-background      /* fondo general de la página */
--color-surface         /* fondo de tarjetas/secciones, contraste contra el fondo */
--color-text-primary    /* texto principal */
--color-text-secondary  /* texto secundario/apoyo */
--color-primary         /* acción principal */
--color-border-default  /* bordes de inputs/tarjetas */
--color-border-focus    /* borde al enfocar un input */
--color-error / --color-success / --color-warning / --color-info
```

Prohibido: escribir colores hexadecimales sueltos directamente en el CSS de una página nueva (`#166534`, `#111`, etc.). Si un color no existe como variable, se agrega a `theme.css`, nunca se hardcodea en el archivo de la pantalla.

Fondo de página vs. fondo de tarjeta: siempre debe haber contraste entre `--color-background` (el fondo general) y `--color-surface` (las tarjetas/secciones de contenido) — igual que en `Ejemplo_aspecto.html` (fondo gris claro, tarjetas blancas). Esto separa visualmente el contenido sin necesitar líneas divisorias.

---

# 3. Tipografía

Familia: fuente nativa del sistema operativo, no una fuente custom que haya que cargar:

```css
font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
```

Esto da una tipografía "nativa" en cada celular (San Francisco en iPhone, Roboto en Android) sin pesar la carga de la página.

Escala de tamaños (mobile):

| Uso | Tamaño | Peso |
|---|---|---|
| Título de pantalla (H1) | 22-24px | 700 |
| Subtítulo / sección (H2) | 18-20px | 600 |
| Encabezado de tarjeta (H3) | 16px | 600 |
| Texto de cuerpo | 15-16px | 400 |
| Texto secundario / ayuda | 13-14px | 400 |

Nunca bajar el texto de cuerpo de 15px — por debajo de eso se vuelve difícil de leer en celular sin hacer zoom.

---

# 4. Espaciado y tamaños

- Grilla base: múltiplos de **8px** para padding y márgenes (8, 16, 24, 32...).
- Radio de esquina único en toda la app: **14px** (`--radius-default`, ya definido) para botones y tarjetas. No mezclar radios distintos entre componentes del mismo tipo.
- Tamaño táctil mínimo: **44x44px** en cualquier elemento interactivo (botón, ítem de menú, ícono clickeable). Es el mínimo recomendado por Apple e inspirado en Material Design para no fallar el toque con el dedo.
- Padding estándar de botón: `12px 20px`.
- Padding estándar de tarjeta/sección: `16px`.

---

# 5. Componentes

### Botón primario
Una sola acción principal por pantalla. Fondo `--color-primary`, texto blanco o negro según contraste, radio `--radius-default`, ancho completo en mobile (`width: 100%`) salvo que haya más de un botón en la misma fila.

### Botón secundario
Fondo neutro (`--color-surface` o transparente), borde `--color-border-default`, mismo radio y padding que el primario. Para acciones que no son la principal de la pantalla (ej. "Cancelar", "Volver").

### Botón de peligro
Fondo o texto `--color-error`. Solo para acciones destructivas (eliminar, cancelar venta). Nunca usar rojo para una acción que no sea destructiva.

### Input
Fondo `--color-input-background`, borde `--color-border-default`, borde `--color-border-focus` al enfocar, radio `--radius-default`, padding vertical suficiente para altura táctil de 44px.

### Tarjeta / Sección
Fondo `--color-surface` sobre `--color-background`, radio `--radius-default`, `--shadow-soft` para profundidad sutil, padding 16px.

### Barra superior (topbar)
Fija arriba, con: botón de volver (←) a la izquierda si la pantalla no es raíz, título centrado o alineado a la izquierda, acción contextual a la derecha si aplica (ej. ⟳ refrescar). Altura y tipografía consistentes en toda la app (ya existe un patrón bueno en `servicios-profesional.html`, se adopta como base).

---

# 6. Menú y submenú (patrón obligatorio en mobile)

El sidebar fijo de ancho en píxeles que existe hoy en `dashboard.html`/`menu.css` **no es el estándar** — ocupa una porción fija y desproporcionada de una pantalla angosta. El patrón correcto para mobile, con muchos ítems y submenús anidados como tiene KIVOR, es:

### Menú: drawer (panel lateral deslizable), no sidebar fijo
- Oculto por defecto. Se abre con un botón hamburguesa (☰) en la topbar.
- Ocupa la pantalla completa o un ancho generoso (ej. 80-85% del ancho) deslizándose desde la izquierda, con fondo oscurecido (backdrop) detrás.
- Se cierra tocando el backdrop, seleccionando un ítem, o con un botón ✕.
- En pantallas grandes (≥768px, tablet/escritorio) puede mostrarse fijo como mejora opcional — nunca al revés (el caso base siempre es el drawer mobile).

### Submenú: acordeón dentro del mismo drawer, no una pantalla nueva
- Tocar un ítem padre expande sus hijos indentados debajo, con una flecha que rota al expandir (patrón que `dashboard.js` ya implementa parcialmente — se formaliza y se le aplica el tamaño táctil de 44px a cada ítem).
- No usar una pantalla/página separada para mostrar submenús — agrega profundidad de navegación innecesaria para algo que debería resolverse con un simple expandir/colapsar.
- El ítem activo (pantalla actual) queda resaltado con `--color-primary` o un fondo distintivo, para que el usuario siempre sepa dónde está.

---

# 7. Ejemplos correctos e incorrectos

**Correcto:** botón "Guardar" con fondo `--color-primary`, ancho completo, 44px de alto, radio 14px.
**Incorrecto:** botón "Guardar" con `background:#111` hardcodeado y padding de 6px (como existe hoy en varias pantallas).

**Correcto:** menú lateral tipo drawer con hamburguesa, oculto por defecto en celular.
**Incorrecto:** sidebar fijo de 240px sin media query (como el `menu.css` actual).

**Correcto:** rojo solo para error/eliminar/vencido.
**Incorrecto:** rojo usado también para destacar un título o un ícono decorativo sin relación con error.

---

# Próximos pasos

Este documento define el estándar. La migración de pantallas existentes (empezando por el menú/dashboard, ya identificado como la violación más visible) se hace de forma incremental, cada vez que se trabaje en esa pantalla — no como una reescritura masiva de una sola vez.
