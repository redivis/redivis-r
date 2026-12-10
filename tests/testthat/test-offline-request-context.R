# What requests tell the API about the client: the session's and the install's
# IDs, and the AI agent in the User-Agent (see R/request_context.R). Runs
# against the mock API in helper-mock-api.R, which records the headers of each
# request, with the install ID kept in a temporary config directory.

# The variables that detect_agent() reads. The tests may themselves be run by
# an agent, so they're all cleared first.
AGENT_VARIABLES <- c(
  "AI_AGENT",
  "AGENT",
  "CURSOR_TRACE_ID",
  "CURSOR_AGENT",
  "CURSOR_EXTENSION_HOST_ROLE",
  "GEMINI_CLI",
  "CODEX_SANDBOX",
  "CODEX_CI",
  "CODEX_THREAD_ID",
  "ANTIGRAVITY_AGENT",
  "AUGMENT_AGENT",
  "OPENCODE",
  "OPENCODE_CLIENT",
  "CLAUDECODE",
  "CLAUDE_CODE",
  "CLAUDE_CODE_IS_COWORK",
  "REPL_ID",
  "COPILOT_MODEL",
  "COPILOT_ALLOW_ALL",
  "COPILOT_GITHUB_TOKEN"
)

UUID_V4 <- "^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"

# Starts from a process that has made no requests: no session ID, install ID,
# or agent has been worked out, and nothing in the environment sets them. The
# install ID goes to a temporary config directory, which is returned (and
# doesn't exist yet).
local_request_context <- function(env = parent.frame()) {
  cached <- c("client_session_id", "device_id", "agent")
  previous <- mget(cached, envir = .redivis_state, ifnotfound = list(NULL))
  forget_request_context()
  withr::defer(
    for (name in cached) assign(name, previous[[name]], envir = .redivis_state),
    envir = env
  )

  config_dir <- file.path(withr::local_tempdir(.local_envir = env), "config")
  withr::local_envvar(
    c(
      stats::setNames(rep(NA, length(AGENT_VARIABLES)), AGENT_VARIABLES),
      REDIVIS_SESSION_ID = NA,
      REDIVIS_DEFAULT_NOTEBOOK = NA,
      REDIVIS_CONFIG_DIR = config_dir
    ),
    .local_envir = env
  )
  config_dir
}

# As a new process would be
forget_request_context <- function() {
  for (name in c("client_session_id", "device_id", "agent")) {
    assign(name, NULL, envir = .redivis_state)
  }
}

read_bytes <- function(path) {
  readBin(path, "raw", file.size(path))
}

# The bytes the mock API serves for a file (see raw_file_contents in
# helper-mock-api.R)
mock_file_bytes <- function(content, size) {
  withr::with_seed(
    sum(utf8ToInt(content)),
    as.raw(sample.int(256, size, replace = TRUE) - 1L)
  )
}

file_mode <- function(path) {
  as.character(file.info(path)$mode)
}

# --- UUIDs ---------------------------------------------------------------------

test_that("generated IDs are random version 4 UUIDs, in lowercase", {
  ids <- replicate(200, generate_uuid())

  expect_true(all(grepl(UUID_V4, ids)))
  expect_equal(anyDuplicated(ids), 0)
  expect_identical(vapply(ids, parse_uuid, character(1), USE.NAMES = FALSE), ids)
})

test_that("generating an ID neither uses nor advances R's random number generator", {
  local_request_context()
  withr::local_seed(42)
  seed <- .Random.seed

  first <- generate_uuid()
  set.seed(42)
  second <- generate_uuid()
  # Everything a first request does, including saving the install ID
  headers <- get_client_headers()

  expect_false(identical(first, second))
  expect_match(headers[["X-Redivis-Device-Id"]], UUID_V4)
  expect_identical(.Random.seed, seed)
})

test_that("only UUIDs in the form the API accepts are recognized", {
  expect_identical(
    parse_uuid("8D0E6F2A-1B3C-4D5E-9F60-718293A4B5C6"),
    "8d0e6f2a-1b3c-4d5e-9f60-718293a4b5c6"
  )
  # Any version, and the nil UUID
  expect_identical(
    parse_uuid("8d0e6f2a-1b3c-7d5e-9f60-718293a4b5c6"),
    "8d0e6f2a-1b3c-7d5e-9f60-718293a4b5c6"
  )
  expect_identical(
    parse_uuid("00000000-0000-0000-0000-000000000000"),
    "00000000-0000-0000-0000-000000000000"
  )

  for (value in list(
    "",
    "session-1",
    "8d0e6f2a1b3c4d5e9f60718293a4b5c6",
    "{8d0e6f2a-1b3c-4d5e-9f60-718293a4b5c6}",
    " 8d0e6f2a-1b3c-4d5e-9f60-718293a4b5c6",
    "8d0e6f2a-1b3c-4d5e-9f60-718293a4b5c6\n",
    "8d0e6f2a-1b3c-4d5e-9f60-718293a4b5c6-00",
    # Not a version, and not the RFC 4122 variant
    "8d0e6f2a-1b3c-0d5e-9f60-718293a4b5c6",
    "8d0e6f2a-1b3c-4d5e-1f60-718293a4b5c6",
    NA_character_,
    NULL,
    42
  )) {
    expect_null(parse_uuid(value), label = deparse(value))
  }
})

# --- Session ID ----------------------------------------------------------------

test_that("the session ID is generated once, and kept for the process", {
  local_request_context()

  session_id <- get_client_session_id()

  expect_match(session_id, UUID_V4)
  expect_identical(get_client_session_id(), session_id)
  expect_identical(
    get_client_headers()[["X-Redivis-Client-Session-Id"]],
    session_id
  )
  # A later change to the environment doesn't replace it
  withr::local_envvar(REDIVIS_SESSION_ID = "8d0e6f2a-1b3c-4d5e-9f60-718293a4b5c6")
  expect_identical(get_client_session_id(), session_id)
})

test_that("a session ID in REDIVIS_SESSION_ID is used, in lowercase", {
  local_request_context()
  withr::local_envvar(REDIVIS_SESSION_ID = "8D0E6F2A-1B3C-4D5E-9F60-718293A4B5C6")

  expect_identical(
    get_client_session_id(),
    "8d0e6f2a-1b3c-4d5e-9f60-718293a4b5c6"
  )
  # Read, never written
  expect_identical(
    Sys.getenv("REDIVIS_SESSION_ID"),
    "8D0E6F2A-1B3C-4D5E-9F60-718293A4B5C6"
  )
})

test_that("a REDIVIS_SESSION_ID that isn't a UUID is ignored", {
  for (value in c("my-pipeline-run", "8d0e6f2a1b3c4d5e9f60718293a4b5c6", "")) {
    local_request_context()
    withr::local_envvar(REDIVIS_SESSION_ID = value)

    expect_match(get_client_session_id(), UUID_V4, label = value)
    expect_identical(Sys.getenv("REDIVIS_SESSION_ID"), value)
  }
})

test_that("the library never sets REDIVIS_SESSION_ID", {
  local_request_context()

  get_client_headers()

  expect_identical(Sys.getenv("REDIVIS_SESSION_ID", unset = NA), NA_character_)
})

test_that("parallel workers share the session's ID", {
  skip_on_os("windows")
  skip_if_not(parallelly::supportsMulticore(), "forking isn't supported here")
  skip_if(parallelly::availableCores() < 2, "needs two cores")
  local_request_context()
  previous_plan <- future::plan(future::multicore, workers = 2)
  withr::defer(future::plan(previous_plan))

  # Not generated before the workers are forked, as when a session's first
  # requests are made in parallel
  worker_ids <- future_map_chunked(1:4, function(i) get_client_session_id())

  expect_match(get_client_session_id(), UUID_V4)
  expect_identical(unique(unlist(worker_ids)), get_client_session_id())
})

test_that("a worker in a session of its own takes the ID it's handed", {
  local_request_context()

  set_client_session_id("8D0E6F2A-1B3C-4D5E-9F60-718293A4B5C6")
  expect_identical(
    get_client_session_id(),
    "8d0e6f2a-1b3c-4d5e-9f60-718293a4b5c6"
  )

  set_client_session_id("not-a-uuid")
  expect_identical(
    get_client_session_id(),
    "8d0e6f2a-1b3c-4d5e-9f60-718293a4b5c6"
  )
})

# --- Install ID ----------------------------------------------------------------

test_that("the install ID is saved to a private file in the config directory", {
  config_dir <- local_request_context()

  device_id <- get_device_id()

  expect_match(device_id, UUID_V4)
  # Just the ID and a line break, which is what the other clients read
  expect_identical(
    read_bytes(file.path(config_dir, "device_id")),
    charToRaw(paste0(device_id, "\n"))
  )
  # No temporary file is left behind
  expect_identical(list.files(config_dir, all.files = TRUE, no.. = TRUE), "device_id")
  skip_on_os("windows")
  expect_identical(file_mode(config_dir), "700")
  expect_identical(file_mode(file.path(config_dir, "device_id")), "600")
})

test_that("the install ID defaults to ~/.redivis, whatever the API endpoint", {
  local_request_context()
  home <- withr::local_tempdir()
  withr::local_envvar(
    HOME = home,
    REDIVIS_CONFIG_DIR = NA,
    REDIVIS_API_ENDPOINT = "https://redivis.example.test/api/v1"
  )

  device_id <- get_device_id()

  # Unlike credentials, which each environment has its own (see
  # get_credentials_dir), an install has one ID
  expect_identical(
    readLines(file.path(home, ".redivis", "device_id")),
    device_id
  )
  expect_false(dir.exists(file.path(home, ".redivis", "environments")))
})

test_that("the install ID is the same for every process, and read only once by each", {
  config_dir <- local_request_context()
  device_id <- get_device_id()

  # A new process reads what the first saved
  forget_request_context()
  expect_identical(get_device_id(), device_id)

  # And then doesn't read it again
  unlink(file.path(config_dir, "device_id"))
  expect_identical(get_device_id(), device_id)
  expect_false(file.exists(file.path(config_dir, "device_id")))
})

test_that("an install ID saved by another client is used as it is", {
  config_dir <- local_request_context()
  dir.create(config_dir)
  # e.g. without the line break, or with Windows' line ending
  for (saved in c(
    "8D0E6F2A-1B3C-4D5E-9F60-718293A4B5C6",
    "8d0e6f2a-1b3c-4d5e-9f60-718293a4b5c6\r\n"
  )) {
    forget_request_context()
    writeBin(charToRaw(saved), file.path(config_dir, "device_id"))

    expect_identical(get_device_id(), "8d0e6f2a-1b3c-4d5e-9f60-718293a4b5c6")
    expect_identical(
      read_bytes(file.path(config_dir, "device_id")),
      charToRaw(saved)
    )
  }
})

test_that("a file that doesn't hold an install ID is replaced", {
  config_dir <- local_request_context()
  dir.create(config_dir)
  for (saved in list(
    raw(0),
    charToRaw("not-an-id\n"),
    charToRaw("8d0e6f2a-1b3c-4d5e-9f60-718293a4b5c6\nand more\n"),
    as.raw(c(0, 255, 0))
  )) {
    forget_request_context()
    writeBin(saved, file.path(config_dir, "device_id"))

    device_id <- get_device_id()

    expect_match(device_id, UUID_V4)
    expect_identical(
      read_bytes(file.path(config_dir, "device_id")),
      charToRaw(paste0(device_id, "\n"))
    )
    expect_identical(
      list.files(config_dir, all.files = TRUE, no.. = TRUE),
      "device_id"
    )
  }
})

test_that("an install ID that another process saved first is the one used", {
  config_dir <- local_request_context()
  dir.create(config_dir)
  device_id_file <- file.path(config_dir, "device_id")
  # As when the file appears between finding it missing and saving a new ID
  writeLines("8d0e6f2a-1b3c-4d5e-9f60-718293a4b5c6", device_id_file)

  expect_identical(
    create_device_id_file(device_id_file),
    "8d0e6f2a-1b3c-4d5e-9f60-718293a4b5c6"
  )
  expect_identical(
    readLines(device_id_file),
    "8d0e6f2a-1b3c-4d5e-9f60-718293a4b5c6"
  )
  expect_identical(
    list.files(config_dir, all.files = TRUE, no.. = TRUE),
    "device_id"
  )
})

test_that("processes that start together settle on one install ID", {
  skip_on_os("windows")
  skip_if_not(parallelly::supportsMulticore(), "forking isn't supported here")
  workers <- min(8, parallelly::availableCores())
  skip_if(workers < 2, "needs two cores")
  config_dir <- local_request_context()
  previous_plan <- future::plan(future::multicore, workers = workers)
  withr::defer(future::plan(previous_plan))

  # Each is forked before any has an install ID, and so finds none saved
  futures <- lapply(seq_len(workers), function(i) {
    future::future({
      forget_request_context()
      get_device_id()
    })
  })
  device_ids <- unlist(future::value(futures))

  expect_length(device_ids, workers)
  expect_identical(
    unique(device_ids),
    readLines(file.path(config_dir, "device_id"))
  )
  expect_identical(
    list.files(config_dir, all.files = TRUE, no.. = TRUE),
    "device_id"
  )
})

test_that("no install ID is sent when it can't be saved", {
  config_dir <- local_request_context()
  # A config directory that can't be created, on any platform: its parent is a
  # file
  writeLines("", file.path(dirname(config_dir), "file"))
  withr::local_envvar(
    REDIVIS_CONFIG_DIR = file.path(dirname(config_dir), "file", "config")
  )

  expect_no_condition(headers <- get_client_headers())

  expect_null(headers[["X-Redivis-Device-Id"]])
  # The rest are sent as usual
  expect_match(headers[["X-Redivis-Client-Session-Id"]], UUID_V4)
  expect_match(headers[["User-Agent"]], "^redivis-r/")
})

test_that("no install ID is sent when the config directory is read-only", {
  skip_on_os("windows")
  config_dir <- local_request_context()
  dir.create(config_dir)
  Sys.chmod(config_dir, "0500")
  withr::defer(Sys.chmod(config_dir, "0700"))
  # e.g. as root, which can write anywhere
  skip_if(file.access(config_dir, 2) == 0, "the directory is writable regardless")

  expect_no_condition(headers <- get_client_headers())

  expect_null(headers[["X-Redivis-Device-Id"]])
  expect_length(list.files(config_dir, all.files = TRUE, no.. = TRUE), 0)
})

test_that("a saved install ID is sent from a read-only config directory", {
  skip_on_os("windows")
  config_dir <- local_request_context()
  dir.create(config_dir)
  writeLines("8d0e6f2a-1b3c-4d5e-9f60-718293a4b5c6", file.path(config_dir, "device_id"))
  Sys.chmod(config_dir, "0500")
  withr::defer(Sys.chmod(config_dir, "0700"))

  expect_identical(get_device_id(), "8d0e6f2a-1b3c-4d5e-9f60-718293a4b5c6")
})

test_that("a notebook has no install ID", {
  config_dir <- local_request_context()
  withr::local_envvar(REDIVIS_DEFAULT_NOTEBOOK = "user.workflow.notebook")

  headers <- get_client_headers()

  expect_null(headers[["X-Redivis-Device-Id"]])
  expect_false(dir.exists(config_dir))
  expect_match(headers[["X-Redivis-Client-Session-Id"]], UUID_V4)

  # Nor is one that was saved before, e.g. to a mounted home directory
  dir.create(config_dir)
  writeLines("8d0e6f2a-1b3c-4d5e-9f60-718293a4b5c6", file.path(config_dir, "device_id"))
  expect_null(get_client_headers()[["X-Redivis-Device-Id"]])
})

test_that("the install ID follows a change of config directory", {
  config_dir <- local_request_context()
  first <- get_device_id()

  other_dir <- file.path(dirname(config_dir), "other")
  withr::local_envvar(REDIVIS_CONFIG_DIR = other_dir)
  second <- get_device_id()

  expect_false(identical(first, second))
  expect_identical(readLines(file.path(other_dir, "device_id")), second)
})

# --- Agent detection -------------------------------------------------------------

test_that("an agent is detected from the variables its harness sets", {
  cases <- list(
    list(c(AI_AGENT = "my-agent"), "my-agent"),
    list(c(AI_AGENT = "  my-agent\n"), "my-agent"),
    list(c(AI_AGENT = "github-copilot-cli"), "github-copilot"),
    list(c(AGENT = "goose"), "goose"),
    list(c(AGENT = " goose "), "goose"),
    list(c(CURSOR_TRACE_ID = "abc123"), "cursor"),
    list(c(CURSOR_AGENT = "1"), "cursor-cli"),
    list(c(CURSOR_EXTENSION_HOST_ROLE = "agent-exec"), "cursor-cli"),
    list(c(GEMINI_CLI = "1"), "gemini"),
    list(c(CODEX_SANDBOX = "seatbelt"), "codex"),
    list(c(CODEX_CI = "1"), "codex"),
    list(c(CODEX_THREAD_ID = "thread"), "codex"),
    list(c(ANTIGRAVITY_AGENT = "1"), "antigravity"),
    list(c(AUGMENT_AGENT = "1"), "augment-cli"),
    list(c(OPENCODE = "1"), "opencode"),
    list(c(OPENCODE_CLIENT = "cli"), "opencode"),
    list(c(CLAUDECODE = "1"), "claude"),
    list(c(CLAUDE_CODE = "1"), "claude"),
    list(c(CLAUDECODE = "1", CLAUDE_CODE_IS_COWORK = "1"), "cowork"),
    list(c(CLAUDE_CODE = "1", CLAUDE_CODE_IS_COWORK = "1"), "cowork"),
    list(c(REPL_ID = "repl"), "replit"),
    list(c(COPILOT_MODEL = "gpt"), "github-copilot"),
    list(c(COPILOT_ALLOW_ALL = "1"), "github-copilot"),
    list(c(COPILOT_GITHUB_TOKEN = "token"), "github-copilot")
  )
  for (case in cases) {
    local_request_context()
    withr::local_envvar(case[[1]])

    expect_identical(
      detect_agent(devin_file = tempfile()),
      case[[2]],
      label = paste(names(case[[1]]), collapse = " + ")
    )
  }
})

test_that("no agent is detected from an ordinary environment", {
  cases <- list(
    character(),
    c(AI_AGENT = "", AGENT = ""),
    c(AI_AGENT = " \t ", AGENT = "\n"),
    c(CURSOR_EXTENSION_HOST_ROLE = "user"),
    c(OPENCODE = "0"),
    c(OPENCODE = "true"),
    c(CLAUDE_CODE_IS_COWORK = "1")
  )
  for (case in cases) {
    local_request_context()
    withr::local_envvar(case)

    expect_null(
      detect_agent(devin_file = tempfile()),
      label = paste(names(case), collapse = " + ")
    )
  }
})

test_that("Devin is detected from the file it leaves", {
  local_request_context()
  devin_file <- withr::local_tempfile()

  expect_null(detect_agent(devin_file = devin_file))

  writeLines("", devin_file)
  expect_identical(detect_agent(devin_file = devin_file), "devin")

  # Only once nothing in the environment names an agent
  withr::local_envvar(REPL_ID = "repl")
  expect_identical(detect_agent(devin_file = devin_file), "replit")
})

test_that("the first check to match names the agent", {
  # Each variable's agent, in the order that they're checked
  ordered <- list(
    c(AI_AGENT = "first"),
    c(AGENT = "second"),
    c(CURSOR_TRACE_ID = "1"),
    c(CURSOR_AGENT = "1"),
    c(GEMINI_CLI = "1"),
    c(CODEX_CI = "1"),
    c(ANTIGRAVITY_AGENT = "1"),
    c(AUGMENT_AGENT = "1"),
    c(OPENCODE = "1"),
    c(CLAUDECODE = "1"),
    c(REPL_ID = "1"),
    c(COPILOT_MODEL = "1")
  )
  expected <- c(
    "first",
    "second",
    "cursor",
    "cursor-cli",
    "gemini",
    "codex",
    "antigravity",
    "augment-cli",
    "opencode",
    "claude",
    "replit",
    "github-copilot"
  )
  for (i in seq_along(ordered)) {
    local_request_context()
    # Along with every variable that's checked after it
    withr::local_envvar(unlist(ordered[i:length(ordered)]))

    expect_identical(
      detect_agent(devin_file = tempfile()),
      expected[[i]],
      label = names(ordered[[i]])
    )
  }
})

test_that("an agent's name is sanitized as the API sanitizes it", {
  expect_identical(sanitize_agent_name("Claude-Code"), "claude-code")
  expect_identical(
    sanitize_agent_name("My Agent/2.1 (beta); x,y"),
    "myagent2.1betaxy"
  )
  expect_identical(sanitize_agent_name("a@b.c_d-e"), "a@b.c_d-e")
  expect_identical(sanitize_agent_name("agent\r\nX-Injected: 1"), "agentx-injected1")
  expect_identical(
    sanitize_agent_name(strrep("a", 100)),
    strrep("a", 64)
  )
  expect_null(sanitize_agent_name("!!! ???"))
  expect_null(sanitize_agent_name(NULL))
})

test_that("a name with nothing left after sanitizing means no agent", {
  local_request_context()
  # The first match still wins: the checks after it aren't made
  withr::local_envvar(AI_AGENT = "(/)", CLAUDECODE = "1")

  expect_null(detect_agent(devin_file = tempfile()))
  expect_false(grepl("agent/", get_user_agent(), fixed = TRUE))
})

# --- User-Agent ----------------------------------------------------------------

test_that("the User-Agent names the library, its version, and the platform", {
  local_request_context()

  expect_identical(
    get_user_agent(),
    sprintf(
      "redivis-r/%s (%s; R/%s.%s)",
      utils::packageVersion("redivis"),
      R.version$platform,
      R.version$major,
      R.version$minor
    )
  )
})

test_that("a detected agent is appended to the User-Agent", {
  local_request_context()
  withr::local_envvar(AI_AGENT = "Claude Code")

  user_agent <- get_user_agent()

  expect_identical(
    user_agent,
    sprintf(
      "redivis-r/%s (%s; R/%s.%s) agent/claudecode",
      utils::packageVersion("redivis"),
      R.version$platform,
      R.version$major,
      R.version$minor
    )
  )
  # As the API matches it
  expect_identical(
    str_match_group(user_agent, "(?i)(?:^|[\\s;])agent/([^\\s;,()]+)"),
    "claudecode"
  )
})

test_that("the agent is detected once per process", {
  local_request_context()
  withr::local_envvar(AGENT = "goose")
  expect_match(get_user_agent(), " agent/goose$")

  withr::local_envvar(AGENT = "amp")
  expect_match(get_user_agent(), " agent/goose$")
})

# --- Requests ------------------------------------------------------------------

# The recorded requests to the API, as opposed to those to signed URLs
api_requests <- function(mock) {
  Filter(function(request) startsWith(request$path, "/api/v1/"), mock$requests())
}

expect_request_context <- function(requests, session_id, device_id, agent = NULL) {
  expect_gt(length(requests), 0)
  for (request in requests) {
    label <- paste(request$method, request$path)
    expect_identical(request$client_session_id, session_id, label = label)
    expect_identical(request$device_id, device_id, label = label)
    expect_match(request$user_agent, "^redivis-r/[0-9.]+ \\(", label = label)
    expect_identical(
      str_match_group(request$user_agent, " agent/(\\S+)$"),
      agent %||% NA_character_,
      label = label
    )
  }
}

test_that("every request to the API carries the session's and the install's IDs, and the agent", {
  mock <- local_mock_api()
  local_request_context()
  withr::local_envvar(CLAUDECODE = "1")

  make_request(path = "/tables/a.b.mock")
  make_request(method = "POST", path = "/tables/a.b.mock/uploads", payload = list(name = "u"))
  make_request(method = "HEAD", path = "/tables/a.b.mock", parse_response = FALSE)
  make_request(path = "/tables/a.b.mock", stream_callback = function(chunk) NULL)
  make_paginated_request(path = "/tables/a.b.mock/variables")

  requests <- api_requests(mock)
  expect_length(requests, 5)
  expect_request_context(
    requests,
    session_id = get_client_session_id(),
    device_id = get_device_id(),
    agent = "claude"
  )
  expect_match(get_client_session_id(), UUID_V4)
  expect_match(get_device_id(), UUID_V4)
})

test_that("retried requests carry the same IDs", {
  mock <- local_mock_api()
  local_request_context()
  mock$set(fail_503 = 3)

  make_request(path = "/tables/a.b.mock")

  requests <- api_requests(mock)
  expect_length(requests, 4)
  expect_request_context(requests, get_client_session_id(), get_device_id())
})

test_that("requests made without credentials carry the IDs too", {
  mock <- local_mock_api(authenticated = FALSE)
  local_request_context()

  make_request(path = "/tables/a.b.mock")

  expect_false(any(mock$authorized()))
  expect_request_context(api_requests(mock), get_client_session_id(), get_device_id())
})

test_that("rows read through a read session carry the IDs", {
  mock <- local_mock_api()
  local_request_context()
  # Too large to read in a single listRows request
  mock$set(num_bytes = 2e8)

  # Read streams are read by a connection, as a table and as a batch reader
  table <- mock_table()$to_arrow_table(progress = FALSE, max_parallelization = 1)
  reader <- mock_table()$to_arrow_batch_reader(progress = FALSE)
  while (!is.null(reader$read_next_batch())) {}

  expect_equal(table$num_rows, 500)
  expect_length(mock$paths("/readStreams/"), 2)
  expect_request_context(api_requests(mock), get_client_session_id(), get_device_id())
})

test_that("file downloads carry the IDs, including when they resume", {
  mock <- local_mock_api()
  local_request_context()
  mock$set(
    raw_files = list(
      f1 = list(content = "one", size = 5000),
      f2 = list(content = "two", size = 5000)
    ),
    truncate_raw_file_once = 1000
  )
  dir <- withr::local_tempdir()
  expected <- mock_file_bytes("one", 5000)

  # One at a time: a download that's resuming, is cut short, and resumes again
  writeBin(expected[1:100], get_partial_download_path(file.path(dir, "f1")))
  perform_retryable_download(
    "/rawFiles/f1",
    download_path = file.path(dir, "f1"),
    start_byte = 100,
    retry_count = 1
  )
  # And several at once, which make their own requests
  perform_parallel_download(
    uris = list("/rawFiles/f1", "/rawFiles/f2"),
    download_paths = file.path(dir, c("a", "b")),
    max_parallelization = 1
  )

  expect_identical(read_bytes(file.path(dir, "f1")), expected)
  expect_identical(read_bytes(file.path(dir, "a")), expected)
  expect_equal(file.size(file.path(dir, "b")), 5000)
  requests <- api_requests(mock)
  expect_length(requests, 4)
  expect_request_context(requests, get_client_session_id(), get_device_id())
})

test_that("uploads to signed URLs carry neither ID, nor the library's User-Agent", {
  mock <- local_mock_api()
  local_request_context()
  withr::local_envvar(CLAUDECODE = "1")
  storage_url <- paste0(
    sub("/api/v1$", "", Sys.getenv("REDIVIS_API_ENDPOINT")),
    "/storage/upload"
  )
  # The IDs exist, and are sent to the API
  make_request(path = "/tables/a.b.mock")

  perform_standard_upload(as.raw(1:10), temp_upload_url = storage_url)
  perform_resumable_upload(as.raw(1:10), temp_upload_url = storage_url)

  requests <- mock$requests()
  storage_requests <- Filter(
    function(request) startsWith(request$path, "/storage/"),
    requests
  )
  expect_length(storage_requests, 3)
  for (request in storage_requests) {
    expect_null(request$client_session_id, label = request$path)
    expect_null(request$device_id, label = request$path)
    expect_false(
      grepl("redivis|agent/", request$user_agent %||% ""),
      label = request$path
    )
  }
  expect_request_context(
    api_requests(mock),
    get_client_session_id(),
    get_device_id(),
    agent = "claude"
  )
})

test_that("a notebook's requests carry the session ID, but no install ID", {
  mock <- local_mock_api()
  config_dir <- local_request_context()
  withr::local_envvar(
    REDIVIS_DEFAULT_NOTEBOOK = "user.workflow.notebook",
    REDIVIS_API_TOKEN = "notebook-token"
  )

  make_request(path = "/tables/a.b.mock")

  expect_request_context(api_requests(mock), get_client_session_id(), device_id = NULL)
  expect_false(dir.exists(config_dir))
})

test_that("a request is made as usual when the install ID can't be saved", {
  mock <- local_mock_api()
  config_dir <- local_request_context()
  writeLines("", file.path(dirname(config_dir), "file"))
  withr::local_envvar(
    REDIVIS_CONFIG_DIR = file.path(dirname(config_dir), "file", "config")
  )

  expect_no_warning(table <- make_request(path = "/tables/a.b.mock"))

  expect_equal(table$name, "mock")
  expect_request_context(api_requests(mock), get_client_session_id(), device_id = NULL)
})

# --- Redirects -------------------------------------------------------------------

# The API redirects some downloads to a signed URL for where the file is
# stored, which the mock API stands in for at /storage/files/, under another
# host name. curl follows the redirect, with the request's headers other than
# its Authorization.
storage_requests <- function(mock) {
  Filter(
    function(request) startsWith(request$path, "/storage/files/"),
    mock$requests()
  )
}

md5_base64 <- function(bytes) {
  jsonlite::base64_enc(as.vector(openssl::md5(bytes)))
}

test_that("a download redirected to another host completes, without the user's credentials", {
  mock <- local_mock_api()
  local_request_context()
  mock$set(
    raw_files = list(
      f1 = list(content = "one", size = 5000),
      f2 = list(content = "two", size = 5000)
    ),
    redirect_raw_files = "storage"
  )
  dir <- withr::local_tempdir()
  expected <- mock_file_bytes("one", 5000)

  # By each way that a file is requested: a download, a ranged read, a stream,
  # and several downloads at once
  perform_retryable_download(
    "/rawFiles/f1",
    download_path = file.path(dir, "f1"),
    md5_hash = md5_base64(expected)
  )
  read <- make_request(
    path = "/rawFiles/f1",
    parse_response = FALSE,
    start_byte = 10,
    end_byte = 19
  )
  streamed <- raw()
  make_request(
    path = "/rawFiles/f1",
    stream_callback = function(chunk) {
      streamed <<- c(streamed, chunk)
      NULL
    }
  )
  perform_parallel_download(
    uris = list("/rawFiles/f1", "/rawFiles/f2"),
    download_paths = file.path(dir, c("a", "b")),
    md5_hashes = list(
      md5_base64(expected),
      md5_base64(mock_file_bytes("two", 5000))
    ),
    max_parallelization = 1
  )

  # Each was read from where it was redirected to, as it was asked for
  expect_identical(read_bytes(file.path(dir, "f1")), expected)
  expect_equal(httr2::resp_status(read), 206)
  expect_identical(httr2::resp_body_raw(read), expected[11:20])
  expect_identical(streamed, expected)
  expect_identical(read_bytes(file.path(dir, "a")), expected)
  expect_identical(read_bytes(file.path(dir, "b")), mock_file_bytes("two", 5000))
  expect_equal(mock$raw_file_ranges(), c("none", "bytes=10-19", "none", "none", "none"))

  # The API was sent the user's credentials and the client's IDs
  expect_length(api_requests(mock), 5)
  expect_true(all(vapply(api_requests(mock), function(r) r$authorized, logical(1))))
  expect_request_context(api_requests(mock), get_client_session_id(), get_device_id())

  # And the other host not the credentials
  expect_length(storage_requests(mock), 5)
  for (request in storage_requests(mock)) {
    expect_match(request$host, "^localhost:")
    expect_false(request$authorized)
  }
})

test_that("a redirected download that's cut short resumes through the API", {
  mock <- local_mock_api()
  local_request_context()
  mock$set(
    raw_files = list(f1 = list(content = "one", size = 5000)),
    redirect_raw_files = "storage",
    truncate_raw_file_once = 1000
  )
  path <- file.path(withr::local_tempdir(), "f1")
  expected <- mock_file_bytes("one", 5000)
  writeBin(expected[1:100], get_partial_download_path(path))

  perform_retryable_download(
    "/rawFiles/f1",
    download_path = path,
    start_byte = 100,
    retry_count = 1,
    md5_hash = md5_base64(expected)
  )

  expect_identical(read_bytes(path), expected)
  expect_equal(mock$raw_file_ranges(), c("bytes=100-", "bytes=1100-"))
  expect_equal(
    sub("\\?.*$", "", mock$paths()),
    rep(c("/api/v1/rawFiles/f1", "/storage/files/f1"), 2)
  )
  for (request in storage_requests(mock)) {
    expect_false(request$authorized)
  }
})

test_that("a download redirected within the API keeps its credentials and IDs", {
  mock <- local_mock_api()
  local_request_context()
  mock$set(
    raw_files = list(
      f1 = list(content = "one", size = 5000),
      f2 = list(content = "two", size = 5000)
    ),
    # By a URL relative to the request's
    redirect_raw_files = "api"
  )
  dir <- withr::local_tempdir()
  expected <- mock_file_bytes("one", 5000)

  perform_retryable_download("/rawFiles/f1", download_path = file.path(dir, "f1"))
  perform_parallel_download(
    uris = list("/rawFiles/f1", "/rawFiles/f2"),
    download_paths = file.path(dir, c("a", "b")),
    max_parallelization = 1
  )

  expect_identical(read_bytes(file.path(dir, "f1")), expected)
  expect_identical(read_bytes(file.path(dir, "a")), expected)
  requests <- api_requests(mock)
  expect_length(requests, 6)
  expect_equal(
    sum(vapply(requests, function(r) identical(r$query$redirected, "true"), logical(1))),
    3
  )
  expect_true(all(vapply(requests, function(r) r$authorized, logical(1))))
  expect_request_context(requests, get_client_session_id(), get_device_id())
})
