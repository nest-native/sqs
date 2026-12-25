import { Injectable } from '@nestjs/common';

export interface Reading {
  sensorId: string;
  celsius: number;
}

/** Stands in for a database whose bulk insert reports the rows it refused. */
@Injectable()
export class ReadingsStore {
  readonly rows: Reading[] = [];
  /** The size of each insert, to show that a batch is one call. */
  readonly inserts: number[] = [];
  /** Sensors whose readings are refused, for now. */
  readonly refused = new Set<string>();
  /** Set to make the whole insert fail, as a lost connection would. */
  offline = false;

  async insertMany(readings: Reading[]): Promise<{ index: number; reason: Error }[]> {
    if (this.offline) {
      throw new Error('The database is offline');
    }
    this.inserts.push(readings.length);
    const rejected: { index: number; reason: Error }[] = [];
    readings.forEach((reading, index) => {
      if (this.refused.has(reading.sensorId)) {
        rejected.push({ index, reason: new Error(`Unknown sensor ${reading.sensorId}`) });
      } else {
        this.rows.push(reading);
      }
    });
    return rejected;
  }
}
