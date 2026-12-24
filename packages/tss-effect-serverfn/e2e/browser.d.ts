interface Window {
  __waitForRpcRelease: (id: number) => Promise<void>;
}
