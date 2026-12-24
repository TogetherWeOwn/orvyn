// What a family of cases.json or of a fuzz.mjs result runs.
import { unpack } from "./build.mjs";

export const archivesOf = ({ best }) => unpack(best.plan).filter(({ route }) => route !== "intake").map(({ route, ...plan }) => plan);
export const jobsOf = (family) => family.together ? 1 : archivesOf(family).length;
