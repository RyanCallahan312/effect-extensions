import { Config, Context, Duration, Effect, Layer, Schedule } from "effect";

const RETRY_BASE_DELAY = Duration.millis(50);

/**
 * The default retry policy: jittered exponential backoff from 50 ms, bounded
 * to `times` retries after the first attempt.
 *
 * @since 0.1.0
 */
const retryPolicy = (times: number) =>
  Schedule.exponential(RETRY_BASE_DELAY).pipe(
    Schedule.jittered,
    Schedule.upTo({ times })
  );

const defaultRetry: Schedule.Schedule<unknown> = retryPolicy(2);

const defaults = {
  /** Timeout for each individual HTTP attempt. Defaults to 1 second. */
  attemptTimeout: Duration.seconds(1),
  /** Base URL of the metadata service. Use http://[fd00:ec2::254] on IPv6-only instances. */
  endpoint: "http://169.254.169.254",
  /** The only retry bound. Custom schedules must stop on their own. */
  retrySchedule: defaultRetry,
  /** Session token lifetime. IMDS receives whole seconds clamped to 1 second through 6 hours. */
  tokenTtl: Duration.hours(6),
};

/**
 * Resolved settings read by every IMDS layer.
 *
 * @since 0.1.0
 */
type AwsImdsSettings = Readonly<typeof defaults>;

/**
 * Partial settings for `AwsImdsConfig.layer` and `AwsImdsConfig.layerConfig`.
 * Omitted fields keep their defaults.
 *
 * @since 0.1.0
 */
type AwsImdsOptions = {
  readonly [K in keyof AwsImdsSettings]?:
    | (AwsImdsSettings[K] extends Duration.Duration
        ? Duration.Input
        : AwsImdsSettings[K])
    | undefined;
};

const resolve = (options: AwsImdsOptions): AwsImdsSettings => ({
  attemptTimeout: Duration.fromInputUnsafe(
    options.attemptTimeout ?? defaults.attemptTimeout
  ),
  endpoint: options.endpoint ?? defaults.endpoint,
  retrySchedule: options.retrySchedule ?? defaults.retrySchedule,
  tokenTtl: Duration.fromInputUnsafe(options.tokenTtl ?? defaults.tokenTtl),
});

/**
 * Settings for the IMDS layers, with defaults when nothing provides them.
 *
 * Provide an override to the layers with `Layer.provide`; merging it beside
 * them has no effect on how they are built.
 *
 * @since 0.1.0
 */
class AwsImdsConfig extends Context.Reference<AwsImdsSettings>(
  "@rc312/effect-aws-imds/AwsImdsConfig",
  { defaultValue: () => defaults }
) {
  /** Overrides the given settings and keeps defaults for the rest. */
  static readonly layer = (options: AwsImdsOptions) =>
    Layer.sync(AwsImdsConfig, () => resolve(options));

  /** Reads settings from `Config`, field by field or as one `Config`. */
  static readonly make = (config: Config.Wrap<AwsImdsOptions>) =>
    Effect.map(Config.unwrap(config), resolve);
  static readonly layerConfig = (config: Config.Wrap<AwsImdsOptions>) =>
    Layer.effect(this, this.make(config));
}

export { AwsImdsConfig, retryPolicy };

export type { AwsImdsOptions, AwsImdsSettings };
