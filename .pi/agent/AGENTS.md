# Clojure Verification Rules

- When writing or changing a Clojure source function, do not guess if it works.

- Always use the `eval_clojure` tool to structurally verify your newly written
  functions.

- If an evaluation throws a syntax or compile error, fix the file and
  re-evaluate immediately.


## Clojure REPL Evaluation Rules

- Prior to calling the `eval_clojure` tool on modified or newly created code,
  detect the target file's namespace by examining the `(ns ...)` declaration at
  the top of the file.

- Always supply this extracted namespace name string to the `ns` argument of
  the `eval_clojure` tool.

- If evaluating a standalone code snippet or an isolated function, wrap the
  expression using an explicit `(binding [*ns* (find-ns 'your-detected-ns)]
  ...)` block or execute `(in-ns 'your-detected-ns)` within the evaluation
  payload to prevent evaluation in the default fallback 'user' namespace.

