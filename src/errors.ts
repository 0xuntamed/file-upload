export class UploadTooLargeError extends Error {
  constructor(limit: number) {
    super(`Upload exceeded the ${limit}-byte limit.`);
    this.name = "UploadTooLargeError";
  }
}

export class VirusSignatureError extends Error {
  constructor() {
    super("The mock virus scanner found its test signature.");
    this.name = "VirusSignatureError";
  }
}

export class UploadCancelledError extends Error {
  constructor(message = "Upload cancelled.") {
    super(message);
    this.name = "UploadCancelledError";
  }
}

export class UploadTimeoutError extends Error {
  constructor(timeoutMs: number) {
    super(`Upload was idle for more than ${timeoutMs}ms.`);
    this.name = "UploadTimeoutError";
  }
}

export class InvalidContentRangeError extends Error {
  constructor(message = "Content-Range must use bytes START-END/TOTAL.") {
    super(message);
    this.name = "InvalidContentRangeError";
  }
}

export class ResumableConflictError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "ResumableConflictError";
  }
}

export class InvalidJsonLineError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "InvalidJsonLineError";
  }
}

export class LineTooLongError extends Error {
  constructor(limitBytes: number) {
    super(`TCP line exceeded the ${limitBytes}-byte limit.`);
    this.name = "LineTooLongError";
  }
}
