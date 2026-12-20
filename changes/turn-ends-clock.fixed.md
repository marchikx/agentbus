- **A turn that ends after the machine's clock was set back still has its
  end recorded.** A turn stopped, or lost with its runner, in that time got
  no `turn.ended` until the service started again, so its result was not
  delivered and a session that asked for it kept waiting.
