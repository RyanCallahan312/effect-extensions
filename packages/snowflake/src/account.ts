import { Option, Predicate } from "effect";

const label = /^[A-Za-z\d](?:[A-Za-z\d_-]{0,61}[A-Za-z\d])?$/u;
const snowflakeDomain = /(?:^|\.)snowflakecomputing\.(?:com|cn|mil)$/iu;
const hostAuthority = /^(?<hostname>[A-Za-z\d_.-]+)(?::(?<port>\d{1,5}))?$/u;
const parseUrl = Option.liftThrowable((value: string) => new URL(value));

const hasHostnameLabels = (hostname: string) =>
  hostname.length <= 253 &&
  hostname.split(".").every((part) => label.test(part));

export const isAccountIdentifier = (account: string) =>
  Predicate.isString(account) &&
  hasHostnameLabels(account) &&
  !snowflakeDomain.test(account);

export const snowflakeOrigin = (account: string, host?: string) => {
  if (host === undefined) {
    const region = account.split(".")[1]?.toLowerCase();
    const domain = region?.startsWith("cn-") ? "cn" : "com";

    const hostname = `${account}.snowflakecomputing.${domain}`;

    return hasHostnameLabels(hostname) ? `https://${hostname}` : undefined;
  }

  if (!Predicate.isString(host)) {
    return;
  }

  const parts = hostAuthority.exec(host)?.groups;
  const hostname = parts?.["hostname"];
  const port = parts?.["port"];

  if (
    !hostname ||
    !hasHostnameLabels(hostname) ||
    (port !== undefined && (Number(port) < 1 || Number(port) > 65_535))
  ) {
    return;
  }

  // Reject alternate spellings of IP addresses that URL parsing would silently rewrite.
  const url = Option.getOrUndefined(parseUrl(`https://${host}`));

  return url?.hostname === hostname.toLowerCase() ? url.origin : undefined;
};

export const jwtAccount = (account: string) => {
  const identifier = Predicate.isString(account) ? account.trim() : "";

  if (!isAccountIdentifier(identifier)) {
    return;
  }

  const [first, scope] = identifier.toUpperCase().split(".", 2);

  if (!first) {
    return;
  }

  // Legacy global endpoints append the connection group to the account identifier.
  const delimiter = scope === "GLOBAL" ? first.lastIndexOf("-") : -1;

  return delimiter > 0 ? first.slice(0, delimiter) : first;
};
