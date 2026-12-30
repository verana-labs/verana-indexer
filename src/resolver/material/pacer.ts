const SLICE_MS = 15
let since = performance.now()
let last: Promise<void> = Promise.resolve()

// Gives way to the event loop once the work since the last time passes a slice; one waiting verification goes on per turn
export function pace(): Promise<void> | undefined {
  if (performance.now() - since < SLICE_MS) return undefined
  last = last.then(
    () =>
      new Promise<void>((resolve) =>
        setImmediate(() => {
          since = performance.now()
          resolve()
        })
      )
  )
  return last
}
