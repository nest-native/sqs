import { createParamDecorator, ExecutionContext } from '@nestjs/common';
import { SqsReceivedMessage } from './driver';
import { SqsBatchContext } from './sqs-batch-context';
import { SqsContext } from './sqs-context';

/**
 * Parameter decorators for `@SqsHandler` methods, in the style of
 * `@nestjs/microservices`' `@Payload()` and `@Ctx()`. They are built with
 * Nest's public `createParamDecorator`, so param-level pipes declared with them
 * (`@SqsMessage(new ValidationPipe())`) run as they do on an HTTP argument.
 *
 * Handlers run under the `'rpc'` execution-context type: the decorators read
 * the parsed payload and the {@link SqsContext} through `switchToRpc()`.
 */

/** What a decorator injects: a value of the message, or one per message of a batch. */
function perMessage<T>(ctx: ExecutionContext, read: (message: SqsContext) => T): T | T[] {
  const context = ctx.switchToRpc().getContext<SqsContext | SqsBatchContext>();
  return context instanceof SqsBatchContext ? context.messages.map(read) : read(context);
}

function property(payload: unknown, name: string): unknown {
  return typeof payload === 'object' && payload !== null ? (payload as Record<string, unknown>)[name] : undefined;
}

/**
 * Inject the message payload: the body parsed as JSON, or the body text when
 * it is not JSON. With a property name, inject that property of an object
 * payload, as `@Payload('id')` does. A batch handler gets an array, with one
 * element per message.
 *
 * @example
 * ```ts
 * @SqsHandler('orders')
 * placed(@SqsMessage() order: OrderPlaced) {}
 * ```
 *
 * @publicApi
 */
export const SqsMessage = createParamDecorator(
  (name: string | undefined, ctx: ExecutionContext): unknown => {
    const rpc = ctx.switchToRpc();
    const payload = rpc.getData<unknown>();
    if (name === undefined) {
      return payload;
    }
    return rpc.getContext<unknown>() instanceof SqsBatchContext
      ? (payload as unknown[]).map(element => property(element, name))
      : property(payload, name);
  },
);

/**
 * Inject the message attributes, decoded (text for `String` and `Number`,
 * bytes for `Binary`); with a name, inject that one attribute. A batch handler
 * gets an array, with one element per message.
 *
 * @example
 * ```ts
 * @SqsHandler('orders')
 * placed(@SqsMessage() order: OrderPlaced, @SqsAttributes('type') type: string) {}
 * ```
 *
 * @publicApi
 */
export const SqsAttributes = createParamDecorator(
  (name: string | undefined, ctx: ExecutionContext): unknown =>
    perMessage<unknown>(ctx, message => {
      const attributes = message.getAttributes();
      return name === undefined ? attributes : attributes[name];
    }),
);

/**
 * Inject the {@link SqsContext}: the queue, the raw message, the receive count,
 * the abort signal, and the manual `delete()` / `changeVisibility()` controls.
 * A batch handler gets the {@link SqsBatchContext}.
 *
 * @publicApi
 */
export const SqsCtx = createParamDecorator(
  (_data: unknown, ctx: ExecutionContext): SqsContext | SqsBatchContext => ctx.switchToRpc().getContext(),
);

/**
 * Inject the message exactly as SQS returned it — the SDK's `Message` shape.
 * A handler migrating from `@ssut/nestjs-sqs` keeps its signature with it:
 * `handle(@SqsRawMessage() message: Message)`. A batch handler gets an array.
 *
 * @publicApi
 */
export const SqsRawMessage = createParamDecorator(
  (_data: unknown, ctx: ExecutionContext): SqsReceivedMessage | SqsReceivedMessage[] =>
    perMessage(ctx, message => message.getMessage()),
);
