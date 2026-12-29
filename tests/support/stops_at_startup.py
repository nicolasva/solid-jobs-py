"""An application that stops the server that its hook receives."""
from solid_jobs import settings

settings.config().on("startup", lambda server: server.stop())
