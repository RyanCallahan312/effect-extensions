import { Buffer } from "node:buffer";

import { profileArrowCells } from "./interval-profile.mjs";
import { profileEnvelope } from "./typed-result-profile.mjs";

export const profileStructuredClient = (body, workload, verifyRows) => {
  const { rowsetBase64, rowtype } = JSON.parse(body.toString("utf-8")).data;
  const ipc = new Uint8Array(Buffer.from(rowsetBase64, "base64"));

  return {
    cells: profileArrowCells(ipc, rowtype, workload, verifyRows),
    envelope: profileEnvelope(body, ipc),
  };
};
