export type Matrix = number[][];

export interface AssignmentTaskPayload {
  matrix: Matrix;
  taxi_positions: number[];
  passenger_pickups: number[];
  passenger_dropoffs: number[];
  num_taxis: number;
  num_pass: number;
  range_start: number;
  range_end: number;
}

export interface AssignmentResultPayload {
  assignment: number[];
  total_cost: number;
  evaluated: number;
  cost_matrix: Matrix;
  pickup_costs: number[];
  delivery_costs: number[];
}

export interface BrokerEnvelope<TPayload> {
  request_id: string;
  task_type: string;
  payload: TPayload;
}
