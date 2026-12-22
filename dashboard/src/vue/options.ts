import type { Ref } from 'vue'

/** An option whose value is a function: a ref of it, or a getter of it
 * (`() => t`). A bare function is refused, since `toValue` would call it as
 * a getter. */
export type RefOrGetter<T> = Readonly<Ref<T | undefined>> | (() => T | undefined)
