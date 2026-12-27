"""The demo shop: which service calls which, and how many workers each replica has."""

DEPS = {
    "gateway": ["orders", "catalog"],
    "orders": ["payments", "inventory"],
    "catalog": ["inventory", "search"],
    "payments": ["ledger"],
    "inventory": [],
    "search": [],
    "ledger": [],
}
WORKERS = {"gateway": 12, "orders": 6, "catalog": 6, "payments": 4,
           "inventory": 3, "search": 3, "ledger": 3}
WORK_SECONDS = 0.03


def descendants(service, deps=DEPS):
    seen, stack = set(), list(deps[service])
    while stack:
        s = stack.pop()
        if s not in seen:
            seen.add(s)
            stack.extend(deps[s])
    return seen
