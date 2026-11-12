// samet-define:literal
const ITEMS = ['at-most-once', 'at-least-once'] as const;
/**
 * What a scheduled run promises: at most once (the default; a run whose pod died stays stuck), or
 * at least once (another pod takes it over; for idempotent jobs, needs a shared store).
 */
export type Delivery = (typeof ITEMS)[number];
/** Every value of `Delivery`. */
export const DeliveryItems: readonly [Delivery, ...Delivery[]] = ITEMS;
