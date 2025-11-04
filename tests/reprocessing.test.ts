describe('consumer reprocessing', () => {
  it('reprocesses message after crash', async () => {
    const processed: string[] = [];
    const message = { key: 'order-1', offset: '0' };

    const consumerRun = async (handler: (msg: typeof message) => Promise<void>) => {
      try {
        await handler(message);
        throw new Error('simulated crash');
      } catch (err) {
        // ignore crash
      }
      await handler(message);
    };

    await consumerRun(async (msg) => {
      processed.push(msg.offset);
    });

    expect(processed).toEqual(['0', '0']);
  });
});
