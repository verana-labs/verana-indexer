import { trqpSchemas } from './schemas'

// The conditions of an authorization at one block, each a fact the reads gave
export type Facts = Record<string, boolean>

// The action's rule for the schema's mode: the condition names of the descriptor, `*` for every mode
export function ruleOf(action: string, mode: string | null): string[] {
  const rules = trqpSchemas().profile.authorization_rules[action]
  return (mode !== null ? rules[mode] : undefined) ?? rules['*']
}

export function holds(rule: string[], facts: Facts): boolean {
  return rule.every((name) => {
    if (!(name in facts)) throw new Error(`the profile names the condition ${name}, which is not implemented`)
    return facts[name]
  })
}
