describe('db connection', () => {
  test('the pool is closed by the service after its last write, not by SIGTERM', async () => {
    const before = [process.listeners('SIGTERM').length, process.listeners('SIGINT').length]
    const { default: knex, closeDb } = await import('../../../src/common/utils/db_connection')
    expect([process.listeners('SIGTERM').length, process.listeners('SIGINT').length]).toEqual(before)
    expect((knex.client as { pool?: unknown }).pool).toBeDefined()
    const closing = closeDb()
    expect(closeDb()).toBe(closing)
    await closing
    expect((knex.client as { pool?: unknown }).pool).toBeUndefined()
  })
})
