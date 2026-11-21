// leyyo-define:literal
const ITEMS = ['stop', 'continue'] as const;
/** What `ctx.addError` does: end the run (`failed`), or collect the error and go on (`partial`). */
export type ErrorMode = (typeof ITEMS)[number];
/** Every value of `ErrorMode`. */
export const ErrorModeItems: readonly [ErrorMode, ...ErrorMode[]] = ITEMS;
