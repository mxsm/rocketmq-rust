export interface JsonSchema {
  type: 'string' | 'integer' | 'boolean' | 'array' | 'object';
  description?: string;
  maxLength?: number;
  pattern?: string;
  enum?: readonly string[];
  minimum?: number;
  maximum?: number;
  maxItems?: number;
  items?: JsonSchema;
  properties?: Record<string, JsonSchema>;
  required?: readonly string[];
  additionalProperties?: false;
}

export interface Schema<T> {
  readonly jsonSchema: JsonSchema;
  accepts(input: unknown): input is T;
}

export type SchemaValue<S> = S extends Schema<infer T> ? T : never;

interface Description {
  description?: string;
}

export function string<const Choice extends string = string>({
  maxLength,
  pattern,
  enum: choices,
  description
}: Description & { maxLength: number; pattern?: string; enum?: readonly Choice[] }): Schema<Choice> {
  const expression = pattern === undefined ? undefined : new RegExp(pattern, 'u');
  return {
    jsonSchema: { type: 'string', maxLength, pattern, enum: choices, description },
    accepts: (input): input is Choice =>
      typeof input === 'string' &&
      // JSON Schema counts Unicode code points.
      input.length <= maxLength * 2 &&
      [...input].length <= maxLength &&
      (expression?.test(input) ?? true) &&
      (choices?.some((choice) => choice === input) ?? true)
  };
}

export function integer({ min, max, description }: Description & { min: number; max: number }): Schema<number> {
  return {
    jsonSchema: { type: 'integer', minimum: min, maximum: max, description },
    accepts: (input): input is number => typeof input === 'number' && Number.isInteger(input) && input >= min && input <= max
  };
}

export function boolean({ description }: Description = {}): Schema<boolean> {
  return {
    jsonSchema: { type: 'boolean', description },
    accepts: (input): input is boolean => typeof input === 'boolean'
  };
}

export function array<T>(item: Schema<T>, { maxItems, description }: Description & { maxItems: number }): Schema<T[]> {
  return {
    jsonSchema: { type: 'array', items: item.jsonSchema, maxItems, description },
    accepts: (input): input is T[] =>
      Array.isArray(input) && input.length <= maxItems &&
      Array.from(input).every((value, index) => Object.prototype.hasOwnProperty.call(input, index) && item.accepts(value))
  };
}

type Properties = Record<string, Schema<unknown>>;
type ObjectValue<P extends Properties, K extends keyof P> = {
  [Key in K]: SchemaValue<P[Key]>;
} & {
  [Key in Exclude<keyof P, K>]?: SchemaValue<P[Key]>;
};

export function object<const P extends Properties, const K extends keyof P & string = never>(
  props: P,
  required: readonly K[] = [],
  { description }: Description = {}
): Schema<ObjectValue<P, K>> {
  return {
    jsonSchema: {
      type: 'object',
      properties: Object.fromEntries(Object.entries(props).map(([key, schema]) => [key, schema.jsonSchema])),
      ...(required.length > 0 && { required }),
      additionalProperties: false,
      description
    },
    accepts(input): input is ObjectValue<P, K> {
      if (typeof input !== 'object' || input === null) return false;
      const prototype = Object.getPrototypeOf(input);
      if (prototype !== Object.prototype && prototype !== null) return false;
      return required.every((key) => Object.prototype.hasOwnProperty.call(input, key)) && Reflect.ownKeys(input).every((key) => {
        if (typeof key !== 'string' || !Object.prototype.hasOwnProperty.call(props, key)) return false;
        const descriptor = Object.getOwnPropertyDescriptor(input, key);
        return descriptor !== undefined && 'value' in descriptor && props[key].accepts(descriptor.value);
      });
    }
  };
}
