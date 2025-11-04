import { deriveState } from './evaluator';

describe('deriveState', () => {
  it('approves when both payment and inventory succeed', () => {
    expect(deriveState({ payment: 'PAID', inventory: 'RESERVED' })).toBe('APPROVED');
  });

  it('rejects when payment fails', () => {
    expect(deriveState({ payment: 'REJECTED', inventory: 'RESERVED' })).toBe('REJECTED');
  });

  it('pending when awaiting stages', () => {
    expect(deriveState({ payment: 'PAID' })).toBe('PENDING');
  });
});
