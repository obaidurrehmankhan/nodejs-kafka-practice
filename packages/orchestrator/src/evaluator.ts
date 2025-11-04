export type OrderStage = {
  payment?: 'PAID' | 'REJECTED';
  inventory?: 'RESERVED' | 'REJECTED';
};

export const deriveState = (stage: OrderStage): 'APPROVED' | 'REJECTED' | 'PENDING' => {
  if (stage.payment === 'PAID' && stage.inventory === 'RESERVED') {
    return 'APPROVED';
  }
  if (stage.payment === 'REJECTED' || stage.inventory === 'REJECTED') {
    return 'REJECTED';
  }
  return 'PENDING';
};
