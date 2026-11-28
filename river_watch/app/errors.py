"""领域错误与 HTTP 状态码映射。"""
from __future__ import annotations


class DomainError(Exception):
    """所有可预期的业务规则违反。"""

    status_code = 400

    def __init__(self, message: str, status_code: int | None = None):
        super().__init__(message)
        self.message = message
        if status_code is not None:
            self.status_code = status_code


class NotFound(DomainError):
    status_code = 404


class Conflict(DomainError):
    status_code = 409


class Unprocessable(DomainError):
    status_code = 422


class Infeasible(DomainError):
    """额度/水流在当前网络下无法兑现（全局可兑现性校验失败）。"""

    status_code = 422
