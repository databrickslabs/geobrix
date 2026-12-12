export function startPath(appYamlText: string): string;

/** Every .js file under a built server folder, except the entry point and the dev stand-ins. */
export function builtModules(serverDir: string, entry?: string): string[];
/** Loads each built module in this process; returns what failed, as `file: message`. */
export function loadBuiltModules(serverDir: string, entry?: string): Promise<string[]>;
