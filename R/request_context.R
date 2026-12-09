# What a request tells the Redivis API about the client making it, beyond the
# library's name and version in the User-Agent: an ID for this R session, an ID
# for this install of the client libraries, and the AI agent running the
# session, if there is one. The API records them with the jobs and uploads that
# a request starts. The Python and JavaScript clients send the same headers,
# share the install ID's file, and detect agents the same way, so the names
# and formats here must stay in step with theirs.
#
# All of it is computed on demand and kept in .redivis_state (see zzz.R), never
# at the top level: see the note at the top of auth.R.

CLIENT_SESSION_ID_HEADER <- "X-Redivis-Client-Session-Id"
DEVICE_ID_HEADER <- "X-Redivis-Device-Id"

# The forms of UUID that the API accepts; it drops an ID in any other form
UUID_PATTERN <- paste0(
  "^([0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}",
  "|0{8}-0{4}-0{4}-0{4}-0{12}",
  "|f{8}-f{4}-f{4}-f{4}-f{12})$"
)

# The UUID in lowercase, or NULL if value isn't one
parse_uuid <- function(value) {
  if (!is.character(value) || length(value) != 1 || is.na(value)) {
    return(NULL)
  }
  # Matched as bytes, so that a value that isn't valid text is simply not a UUID
  if (!grepl(UUID_PATTERN, value, ignore.case = TRUE, useBytes = TRUE)) {
    return(NULL)
  }
  tolower(value)
}

# A random (version 4) UUID. Like random_id(), its bytes come from the
# operating system rather than R's random number generator, so it doesn't
# repeat after set.seed(), and generating it never changes the numbers that a
# script goes on to draw.
generate_uuid <- function() {
  bytes <- as.integer(openssl::rand_bytes(16))
  bytes[7] <- bitwOr(bitwAnd(bytes[7], 15L), 64L) # Version 4
  bytes[9] <- bitwOr(bitwAnd(bytes[9], 63L), 128L) # RFC 4122 variant
  hex <- sprintf("%02x", bytes)
  paste(
    paste(hex[1:4], collapse = ""),
    paste(hex[5:6], collapse = ""),
    paste(hex[7:8], collapse = ""),
    paste(hex[9:10], collapse = ""),
    paste(hex[11:16], collapse = ""),
    sep = "-"
  )
}

# Identifies this R session: generated before its first request, and kept for
# as long as the process lives. Whatever runs several processes as one job can
# give them all the same ID by setting REDIVIS_SESSION_ID, which is only ever
# read here, never set.
get_client_session_id <- function() {
  if (is.null(.redivis_state$client_session_id)) {
    .redivis_state$client_session_id <-
      parse_uuid(Sys.getenv("REDIVIS_SESSION_ID")) %||% generate_uuid()
  }
  .redivis_state$client_session_id
}

# Parallel workers are part of the session that started them. Forked workers
# inherit its ID along with the rest of its state; others are handed it (see
# future_map_chunked).
set_client_session_id <- function(session_id) {
  session_id <- parse_uuid(session_id)
  if (!is.null(session_id)) {
    .redivis_state$client_session_id <- session_id
  }
  invisible(NULL)
}

# Identifies this install of the Redivis client libraries: a random ID kept in
# the config directory, where the Python and JavaScript clients read and write
# the same file. It's read once (per config directory) and then kept for the
# process. NULL when there isn't one to send:
#   - in a Redivis notebook, which isn't an install of the user's own
#   - when the ID couldn't be saved, since one that isn't saved would differ
#     with every session, identifying nothing
get_device_id <- function() {
  if (!is.na(Sys.getenv("REDIVIS_DEFAULT_NOTEBOOK", unset = NA))) {
    return(NULL)
  }
  config_dir <- get_redivis_dir()
  cached <- .redivis_state$device_id
  if (is.null(cached) || !identical(cached$config_dir, config_dir)) {
    cached <- list(config_dir = config_dir, id = load_device_id(config_dir))
    .redivis_state$device_id <- cached
  }
  cached$id
}

# The saved install ID, first creating it if there isn't a valid one. Never
# raises an error or a warning: a config directory that can't be written just
# means that no install ID is sent.
load_device_id <- function(config_dir) {
  device_id_file <- file.path(config_dir, "device_id")
  tryCatch(
    suppressWarnings(
      read_device_id_file(device_id_file) %||%
        create_device_id_file(device_id_file)
    ),
    error = function(e) NULL
  )
}

# The ID in the file, or NULL if it's missing or holds anything other than a
# UUID (and the line break that follows it)
read_device_id_file <- function(device_id_file) {
  if (!file.exists(device_id_file)) {
    return(NULL)
  }
  tryCatch(
    parse_uuid(trimws(rawToChar(readBin(device_id_file, "raw", n = 64)))),
    error = function(e) NULL
  )
}

create_device_id_file <- function(device_id_file) {
  config_dir <- dirname(device_id_file)
  # As for the credentials kept alongside it (see write_cached_credentials):
  # private to this user from the moment it's created, and written to a
  # temporary file that's then moved into place, so that another process never
  # reads a partial ID
  old_umask <- Sys.umask("077")
  on.exit(Sys.umask(old_umask), add = TRUE)
  dir.create(config_dir, showWarnings = FALSE, recursive = TRUE, mode = "0700")
  # Named with random_id() rather than tempfile(), whose names can repeat
  # across forked processes
  temp_file <- file.path(config_dir, paste0(".device_id.", random_id()))
  # A no-op once the file has been moved into place
  on.exit(unlink(temp_file), add = TRUE)
  # Written as bytes, so that the line ending is the same on every platform
  writeBin(charToRaw(paste0(generate_uuid(), "\n")), temp_file)
  Sys.chmod(temp_file, "0600", use_umask = FALSE)

  # Unlike renaming, linking fails if the file exists. So if another process
  # (running any of the client libraries) created it in the meantime, its ID
  # stays in place, and is the one used below.
  if (
    !suppressWarnings(file.link(temp_file, device_id_file)) &&
      is.null(read_device_id_file(device_id_file))
  ) {
    # Either the file holds something other than an ID, to be replaced, or the
    # filesystem doesn't support hard links
    file.rename(temp_file, device_id_file)
  }

  # Whatever the file now holds is the install's ID, whoever wrote it. If
  # nothing could be saved, there's none.
  read_device_id_file(device_id_file)
}

# The AI agent (e.g. "claude" or "cursor") that this session is running under,
# or NULL. Detected once per process.
get_agent_name <- function() {
  if (is.null(.redivis_state$agent)) {
    .redivis_state$agent <- list(
      name = tryCatch(detect_agent(), error = function(e) NULL)
    )
  }
  .redivis_state$agent$name
}

# Agent harnesses identify themselves through the environment of the processes
# they run. The checks are made in this order, and the first to match names the
# agent. AI_AGENT, and everything from CURSOR_TRACE_ID on, are the checks made
# by @vercel/detect-agent (as of 2026-12-08); AGENT is the second standard
# variable that huggingface_hub honours. The Python and JavaScript clients
# make the same checks, so any change here belongs in all three.
detect_agent <- function(devin_file = "/opt/.devin") {
  env <- function(name) Sys.getenv(name)
  is_set <- function(...) any(nzchar(Sys.getenv(c(...))))
  trim <- function(value) trimws(value, whitespace = "[\\h\\v]")

  name <- if (nzchar(trim(env("AI_AGENT")))) {
    ai_agent <- trim(env("AI_AGENT"))
    if (ai_agent == "github-copilot-cli") "github-copilot" else ai_agent
  } else if (nzchar(trim(env("AGENT")))) {
    trim(env("AGENT"))
  } else if (is_set("CURSOR_TRACE_ID")) {
    "cursor"
  } else if (
    is_set("CURSOR_AGENT") || env("CURSOR_EXTENSION_HOST_ROLE") == "agent-exec"
  ) {
    "cursor-cli"
  } else if (is_set("GEMINI_CLI")) {
    "gemini"
  } else if (is_set("CODEX_SANDBOX", "CODEX_CI", "CODEX_THREAD_ID")) {
    "codex"
  } else if (is_set("ANTIGRAVITY_AGENT")) {
    "antigravity"
  } else if (is_set("AUGMENT_AGENT")) {
    "augment-cli"
  } else if (env("OPENCODE") == "1" || is_set("OPENCODE_CLIENT")) {
    "opencode"
  } else if (is_set("CLAUDECODE", "CLAUDE_CODE")) {
    if (is_set("CLAUDE_CODE_IS_COWORK")) "cowork" else "claude"
  } else if (is_set("REPL_ID")) {
    "replit"
  } else if (
    is_set("COPILOT_MODEL", "COPILOT_ALLOW_ALL", "COPILOT_GITHUB_TOKEN")
  ) {
    "github-copilot"
  } else if (file.exists(devin_file)) {
    "devin"
  }

  sanitize_agent_name(name)
}

# The name as the API will read it: in lowercase, without any character other
# than a-z, 0-9, and @._-, and at most 64 characters long. NULL if that leaves
# nothing.
sanitize_agent_name <- function(name) {
  if (is.null(name)) {
    return(NULL)
  }
  name <- substr(gsub("[^a-z0-9@._-]", "", tolower(name)), 1, 64)
  if (nzchar(name)) name else NULL
}

# The headers that carry the session's and the install's IDs. They accompany
# every request to the Redivis API, and aren't added to a request to anywhere
# else (e.g. to the signed URLs that files are uploaded to). A download that
# the API redirects to its own storage takes them along with the request's
# other headers, since curl follows the redirect. Looking the IDs up never
# fails a request: an ID that can't be had is left out.
get_request_context_headers <- function() {
  headers <- list()
  headers[[CLIENT_SESSION_ID_HEADER]] <- tryCatch(
    get_client_session_id(),
    error = function(e) NULL
  )
  headers[[DEVICE_ID_HEADER]] <- tryCatch(
    get_device_id(),
    error = function(e) NULL
  )
  headers
}
