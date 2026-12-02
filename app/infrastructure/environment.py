"""加载项目目录外的本机配置，保留进程环境变量的优先级。"""
import os
from pathlib import Path

from dotenv import load_dotenv

def environment_file() -> Path:
    explicit = os.getenv("CARTBRIDGE_ENV_FILE")
    if explicit:
        return Path(explicit).expanduser()
    if os.name == "nt":
        local = Path(os.getenv("LOCALAPPDATA", str(Path.home() / "AppData" / "Local")))
        return local / "CartBridge" / "development.env"
    config = Path(os.getenv("XDG_CONFIG_HOME", str(Path.home() / ".config")))
    return config / "cartbridge" / "development.env"


def load_environment(path: Path | None = None) -> None:
    from app.infrastructure.langfuse_config import LANGFUSE_FIELDS, LangfuseConfig

    path = path or environment_file()
    if not path.is_file():
        return
    # Langfuse 字段保留原文，避免 dotenv 展开其中的美元符号。
    langfuse = LangfuseConfig.from_env(path, environ={})
    for name, value in zip(LANGFUSE_FIELDS, (langfuse.base_url, langfuse.public_key, langfuse.secret_key)):
        if value:
            os.environ.setdefault(name, value)
    load_dotenv(path)
