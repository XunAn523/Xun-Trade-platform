#define PY_SSIZE_T_CLEAN
#include <Python.h>
#include "xuntrade/dual_channel_v2/transport.hpp"
#include "xuntrade/dual_channel_v2/owner.hpp"
#include "xuntrade/dual_channel_v2/owner_priority.hpp"
#include "xuntrade/dual_channel_v2/persistence.hpp"
#include "xuntrade/dual_channel_v2/benchmark.hpp"
#include "xuntrade/dual_channel_v2/waiter.hpp"
#include <stdexcept>

using namespace xuntrade::v2;
namespace {
constexpr const char* capsule_name = "xuntrade.dual_channel_v2.Mapping";
void translate() {
    try { throw; }
    catch (const std::bad_alloc&) { PyErr_NoMemory(); }
    catch (const std::invalid_argument& e) { PyErr_SetString(PyExc_ValueError, e.what()); }
    catch (const std::exception& e) { PyErr_SetString(PyExc_RuntimeError, e.what()); }
}
Mapping* mapping(PyObject* obj) { return static_cast<Mapping*>(PyCapsule_GetPointer(obj, capsule_name)); }
void destroy(PyObject* obj) { delete mapping(obj); }
PyObject* open_mapping(PyObject*, PyObject* args) {
    const char* name; int create, lock; PyObject* config;
    if (!PyArg_ParseTuple(args, "spOp", &name, &create, &config, &lock)) return nullptr;
    if (!PyTuple_CheckExact(config) || (PyTuple_GET_SIZE(config) != 10 && PyTuple_GET_SIZE(config) != 11)) {
        PyErr_SetString(PyExc_ValueError, "expected 10 or 11 integer settings"); return nullptr;
    }
    std::uint64_t n[11]{};
    for (int i = 0; i < PyTuple_GET_SIZE(config); ++i) {
        auto* obj = PyTuple_GET_ITEM(config, i);
        if (!PyLong_CheckExact(obj)) { PyErr_SetString(PyExc_ValueError, "builtin integer required"); return nullptr; }
        n[i] = PyLong_AsUnsignedLongLong(obj); if (PyErr_Occurred()) return nullptr;
        if (((i >= 3 && i < 9) || i == 10) && n[i] > UINT32_MAX) { PyErr_SetString(PyExc_ValueError, "settings overflow"); return nullptr; }
    }
    Settings c{n[0], n[1], n[2], static_cast<std::uint32_t>(n[3]), static_cast<std::uint32_t>(n[4]),
        static_cast<std::uint32_t>(n[5]), static_cast<std::uint32_t>(n[6]), static_cast<std::uint32_t>(n[7]),
        static_cast<std::uint32_t>(n[8]), n[9], static_cast<std::uint32_t>(n[10])};
    try {
        auto m = std::make_unique<Mapping>(name, create != 0, c, lock != 0);
        auto* result = PyCapsule_New(m.get(), capsule_name, destroy);
        if (result) m.release(); return result;
    } catch (...) { translate(); return nullptr; }
}
bool parse_event(PyObject* obj, Event& event) {
    if (!PyBytes_CheckExact(obj) || PyBytes_GET_SIZE(obj) != frame_size) {
        PyErr_SetString(PyExc_ValueError, "expected immutable v2 frame"); return false;
    }
    Frame frame; std::memcpy(frame.data(), PyBytes_AS_STRING(obj), frame_size);
    if (!decode(frame, event)) { PyErr_SetString(PyExc_ValueError, "invalid v2 frame"); return false; }
    return true;
}
PyObject* roundtrip(PyObject*, PyObject* obj) {
    Event event; if (!parse_event(obj, event)) return nullptr;
    auto frame = encode(event);
    return PyBytes_FromStringAndSize(reinterpret_cast<const char*>(frame.data()), frame.size());
}
PyObject* push(PyObject*, PyObject* args) {
    PyObject *obj, *data; unsigned id;
    if (!PyArg_ParseTuple(args, "OIO", &obj, &id, &data)) return nullptr;
    auto* m = mapping(obj); if (!m) return nullptr;
    Event e; if (!parse_event(data, e)) return nullptr;
    try {
        auto ring = m->ring(id);
        bool ok = id == callbacks ? ring.push_multi(e) : ring.push(e);
        if (!ok && id == callbacks) m->header().fault.value.fetch_or(callback_gap, relaxed);
        return PyBool_FromLong(ok);
    } catch (...) { translate(); return nullptr; }
}
PyObject* take(PyObject*, PyObject* args) {
    PyObject* obj; unsigned id;
    if (!PyArg_ParseTuple(args, "OI", &obj, &id)) return nullptr;
    auto* m = mapping(obj); if (!m) return nullptr;
    try {
        auto ring = m->ring(id);
        const auto* e = id == callbacks ? ring.front_multi() : ring.front();
        if (!e) Py_RETURN_NONE;
        auto frame = encode(*e);
        auto* result = PyBytes_FromStringAndSize(reinterpret_cast<const char*>(frame.data()), frame.size());
        if (result) { if (id == callbacks) ring.pop_multi(); else ring.pop(); }
        return result;
    } catch (...) { translate(); return nullptr; }
}
PyObject* info(PyObject*, PyObject* obj) {
    auto* m = mapping(obj); if (!m) return nullptr;
    auto& h = m->header();
    return Py_BuildValue("{s:K,s:K,s:O,s:K,s:K,s:K,s:K,s:K,s:K,s:K,s:K,s:K,s:K,s:K,s:K,s:K,s:K,s:K,s:K,s:K,s:K}",
        "address", static_cast<unsigned long long>(m->address()),
        "bytes", static_cast<unsigned long long>(m->bytes()), "locked", m->locked() ? Py_True : Py_False,
        "published_seq", h.published.value.load(acquire), "captured_seq", h.captured.value.load(acquire),
        "durable_seq", h.durable.value.load(acquire), "oms_applied_seq", h.oms_applied.value.load(acquire),
        "fault", h.fault.value.load(acquire), "sdk_calls", h.sdk_calls.value.load(acquire),
        "held", h.held.value.load(acquire), "ready", h.ready.value.load(acquire),
        "oms_gap", h.oms_gap.value.load(acquire), "congested", h.congested.value.load(acquire),
        "spent", h.spent.value.load(acquire), "reply_gap", h.reply_gap.value.load(acquire),
        "stop", h.stop.value.load(acquire), "pause", h.pause.value.load(acquire),
        "snapshot_applied_seq", h.snapshot_applied.value.load(acquire),
        "snapshot_written_seq", h.snapshot_written.value.load(acquire),
        "snapshot_fault", h.snapshot_fault.value.load(acquire), "oms_wait_mode", h.oms_wait_mode.value.load(acquire));
}
PyObject* claim(PyObject*, PyObject* args) {
    PyObject* obj; unsigned role; unsigned long long token;
    if (!PyArg_ParseTuple(args, "OIK", &obj, &role, &token)) return nullptr;
    auto* m = mapping(obj); if (!m) return nullptr;
    try { m->claim(role, token); Py_RETURN_NONE; } catch (...) { translate(); return nullptr; }
}
PyObject* unclaim(PyObject*, PyObject* args) {
    PyObject* obj; unsigned role; unsigned long long token;
    if (!PyArg_ParseTuple(args, "OIK", &obj, &role, &token)) return nullptr;
    auto* m = mapping(obj); if (!m) return nullptr;
    m->unclaim(role, token); Py_RETURN_NONE;
}
struct OwnerHandle {
    PyObject* mapping_ref;
    OfflineSdk sdk;
    ScanPolicy policy;
    bool above_normal{}, highest{}, performance_pool{}, efficiency_pools{}, probe_15{};
    std::uint64_t owner_mask{}, driver_mask{};
    std::unique_ptr<Owner> owner;
    OwnerHandle(PyObject* obj, Mapping& m, std::uint64_t token, Kind kind, ScanPolicy policy_)
        : mapping_ref(obj), sdk(kind), policy(policy_), owner(std::make_unique<Owner>(m, sdk, token)) { Py_INCREF(obj); }
    ~OwnerHandle() { owner.reset(); Py_DECREF(mapping_ref); }
};
constexpr const char* owner_name = "xuntrade.dual_channel_v2.OfflineOwner";
void destroy_owner(PyObject* obj) { delete static_cast<OwnerHandle*>(PyCapsule_GetPointer(obj, owner_name)); }
PyObject* create_owner(PyObject*, PyObject* args) {
    PyObject* obj; unsigned long long token; unsigned outcome;
    PyObject* catch_up = Py_False;
    PyObject* above_normal = Py_False;
    PyObject* highest = Py_False;
    PyObject* pool = Py_False;
    PyObject* efficient = Py_False;
    PyObject* probe = Py_False;
    unsigned long long owner_mask{}, driver_mask{};
    if (!PyArg_ParseTuple(args, "OKI|O!O!O!O!O!O!KK", &obj, &token, &outcome, &PyBool_Type, &catch_up,
                          &PyBool_Type, &above_normal, &PyBool_Type, &highest,
                          &PyBool_Type, &pool, &PyBool_Type, &efficient,
                          &PyBool_Type, &probe, &owner_mask, &driver_mask)) return nullptr;
    if ((owner_mask || driver_mask) && probe != Py_True) {
        PyErr_SetString(PyExc_ValueError, "CPU masks require a short 500k probe");
        return nullptr;
    }
    if (probe == Py_True && (efficient != Py_True || above_normal == Py_True || highest == Py_True)) {
        PyErr_SetString(PyExc_ValueError, "priority 15 needs isolated efficiency pools and no other priority");
        return nullptr;
    }
    if (pool == Py_True && efficient == Py_True) {
        PyErr_SetString(PyExc_ValueError, "choose one EMS CPU pool");
        return nullptr;
    }
    if (above_normal == Py_True && highest == Py_True) {
        PyErr_SetString(PyExc_ValueError, "choose one EMS thread priority");
        return nullptr;
    }
    auto* m = mapping(obj); if (!m) return nullptr;
    if (outcome < 11 || outcome > 13) { PyErr_SetString(PyExc_ValueError, "invalid offline SDK outcome"); return nullptr; }
    try {
        auto policy = catch_up == Py_True ? ScanPolicy::catch_up : ScanPolicy::single;
        auto owner = std::make_unique<OwnerHandle>(obj, *m, token, static_cast<Kind>(outcome), policy);
        owner->above_normal = above_normal == Py_True;
        owner->highest = highest == Py_True;
        owner->performance_pool = pool == Py_True;
        owner->efficiency_pools = efficient == Py_True;
        owner->probe_15 = probe == Py_True;
        owner->owner_mask = owner_mask;
        owner->driver_mask = driver_mask;
        auto* result = PyCapsule_New(owner.get(), owner_name, destroy_owner);
        if (result) owner.release(); return result;
    } catch (...) { translate(); return nullptr; }
}
PyObject* step_owner(PyObject*, PyObject* obj) {
    auto* owner = static_cast<OwnerHandle*>(PyCapsule_GetPointer(obj, owner_name));
    if (!owner) return nullptr;
    return PyBool_FromLong(owner->owner->step(monotonic_ns(), owner->policy));
}
struct AllowThreads {
    PyThreadState* state = PyEval_SaveThread();
    ~AllowThreads() { PyEval_RestoreThread(state); }
};
PyObject* probe_layout(PyObject*, PyObject*) {
    try {
        const auto layout = probe_topology();
        auto* list = PyList_New(static_cast<Py_ssize_t>(layout.l2.size()));
        if (!list) return nullptr;
        for (std::size_t i = 0; i < layout.l2.size(); ++i) {
            auto* item = PyLong_FromUnsignedLongLong(layout.l2[i]);
            if (!item) { Py_DECREF(list); return nullptr; }
            PyList_SET_ITEM(list, static_cast<Py_ssize_t>(i), item);
        }
        return Py_BuildValue("(KKKN)", static_cast<unsigned long long>(layout.low),
                             static_cast<unsigned long long>(layout.high),
                             static_cast<unsigned long long>(layout.allowed), list);
    } catch (...) { translate(); return nullptr; }
}
PyObject* probe_masks(PyObject*, PyObject* args) {
    unsigned long long a{}, b{};
    if (!PyArg_ParseTuple(args, "|KK", &a, &b)) return nullptr;
    try {
        const auto pools = probe_pools(a, b);
        return Py_BuildValue("(KKKi)", static_cast<unsigned long long>(pools.owner),
                             static_cast<unsigned long long>(pools.driver),
                             static_cast<unsigned long long>(pools.background), int(pools.calibrated));
    } catch (...) { translate(); return nullptr; }
}
PyObject* efficient_masks(PyObject*, PyObject*) {
    try {
        return Py_BuildValue("(KK)",
            static_cast<unsigned long long>(cpu_pool_mask(Placement::efficient_owner)),
            static_cast<unsigned long long>(cpu_pool_mask(Placement::efficient_driver)));
    } catch (...) { translate(); return nullptr; }
}
PyObject* pool_mask(PyObject*, PyObject*) {
    try { return PyLong_FromUnsignedLongLong(owner_pool_mask()); }
    catch (...) { translate(); return nullptr; }
}
PyObject* run_owner(PyObject*, PyObject* obj) {
    auto* owner = static_cast<OwnerHandle*>(PyCapsule_GetPointer(obj, owner_name));
    if (!owner) return nullptr;
    try {
        AllowThreads unlocked;
        ScopedOwnerPool placement(owner->performance_pool || owner->efficiency_pools,
                                  owner->efficiency_pools ? Placement::efficient_owner : Placement::owner, owner->probe_15,
                                  owner->owner_mask, owner->driver_mask);
        OwnerPriority priority(owner->above_normal, owner->highest, owner->probe_15);
        owner->owner->run(owner->policy);
    } catch (...) { translate(); return nullptr; }
    Py_RETURN_NONE;
}
PyObject* stop(PyObject*, PyObject* args) {
    PyObject* obj; unsigned long long mask;
    if (!PyArg_ParseTuple(args, "OK", &obj, &mask)) return nullptr;
    auto* m = mapping(obj); if (!m) return nullptr;
    m->header().stop.value.fetch_or(mask, release); Py_RETURN_NONE;
}
template<class T> struct WorkerHandle {
    PyObject* mapping_ref;
    std::unique_ptr<T> worker;
    WorkerHandle(PyObject* obj, std::unique_ptr<T> value) : mapping_ref(obj), worker(std::move(value)) { Py_INCREF(obj); }
    ~WorkerHandle() { worker.reset(); Py_DECREF(mapping_ref); }
};
constexpr const char* capture_name = "xuntrade.dual_channel_v2.Capture";
constexpr const char* wal_name = "xuntrade.dual_channel_v2.Wal";
constexpr const char* waiter_name = "xuntrade.dual_channel_v2.OmsWaiter";
void destroy_waiter(PyObject* obj) { delete static_cast<WorkerHandle<OmsWaiter>*>(PyCapsule_GetPointer(obj, waiter_name)); }
PyObject* create_waiter(PyObject*, PyObject* args) {
    PyObject* obj; unsigned long long token;
    if (!PyArg_ParseTuple(args, "OK", &obj, &token)) return nullptr;
    auto* m = mapping(obj); if (!m) return nullptr;
    try {
        auto holder = std::make_unique<WorkerHandle<OmsWaiter>>(obj, std::make_unique<OmsWaiter>(*m, token));
        auto* result = PyCapsule_New(holder.get(), waiter_name, destroy_waiter);
        if (result) holder.release(); return result;
    } catch (...) { translate(); return nullptr; }
}
PyObject* wait_oms(PyObject*, PyObject* obj) {
    auto* holder = static_cast<WorkerHandle<OmsWaiter>*>(PyCapsule_GetPointer(obj, waiter_name));
    if (!holder) return nullptr;
    try {
        bool result;
        { AllowThreads unlocked; result = holder->worker->wait(); }
        return PyBool_FromLong(result);
    } catch (...) { translate(); return nullptr; }
}
void destroy_capture(PyObject* obj) { delete static_cast<WorkerHandle<Capture>*>(PyCapsule_GetPointer(obj, capture_name)); }
void destroy_wal(PyObject* obj) { delete static_cast<WorkerHandle<Wal>*>(PyCapsule_GetPointer(obj, wal_name)); }
PyObject* create_capture(PyObject*, PyObject* args) {
    PyObject* obj; unsigned long long token;
    if (!PyArg_ParseTuple(args, "OK", &obj, &token)) return nullptr;
    auto* m = mapping(obj); if (!m) return nullptr;
    try {
        auto holder = std::make_unique<WorkerHandle<Capture>>(obj, std::make_unique<Capture>(*m, token));
        auto* result = PyCapsule_New(holder.get(), capture_name, destroy_capture);
        if (result) holder.release(); return result;
    } catch (...) { translate(); return nullptr; }
}
PyObject* step_capture(PyObject*, PyObject* args) {
    PyObject* obj; unsigned fault = 0;
    if (!PyArg_ParseTuple(args, "O|I", &obj, &fault)) return nullptr;
    auto* holder = static_cast<WorkerHandle<Capture>*>(PyCapsule_GetPointer(obj, capture_name));
    if (!holder) return nullptr;
    return PyBool_FromLong(holder->worker->step(fault));
}
PyObject* run_capture(PyObject*, PyObject* obj) {
    auto* holder = static_cast<WorkerHandle<Capture>*>(PyCapsule_GetPointer(obj, capture_name));
    if (!holder) return nullptr;
    { AllowThreads unlocked; holder->worker->run(); } Py_RETURN_NONE;
}
PyObject* create_wal(PyObject*, PyObject* args) {
    PyObject* obj; const char* path; unsigned batch, segment, maximum; unsigned long long ns, token;
    int diagnose = 0;
    if (!PyArg_ParseTuple(args, "OsIIIKK|p", &obj, &path, &batch, &segment, &maximum, &ns, &token, &diagnose)) return nullptr;
    auto* m = mapping(obj); if (!m) return nullptr;
    try {
        auto holder = std::make_unique<WorkerHandle<Wal>>(obj, std::make_unique<Wal>(*m,
            std::filesystem::u8path(path), WalSettings{batch, segment, maximum, ns}, token, diagnose != 0));
        auto* result = PyCapsule_New(holder.get(), wal_name, destroy_wal);
        if (result) holder.release(); return result;
    } catch (...) { translate(); return nullptr; }
}
PyObject* step_wal(PyObject*, PyObject* args) {
    PyObject* obj; int force = 0; unsigned fault = 0;
    if (!PyArg_ParseTuple(args, "O|pI", &obj, &force, &fault)) return nullptr;
    auto* holder = static_cast<WorkerHandle<Wal>*>(PyCapsule_GetPointer(obj, wal_name));
    if (!holder) return nullptr;
    try { return PyBool_FromLong(holder->worker->step(force != 0, fault)); }
    catch (...) { translate(); return nullptr; }
}
PyObject* run_wal(PyObject*, PyObject* obj) {
    auto* holder = static_cast<WorkerHandle<Wal>*>(PyCapsule_GetPointer(obj, wal_name));
    if (!holder) return nullptr;
    try { { AllowThreads unlocked; holder->worker->run(); } Py_RETURN_NONE; }
    catch (...) { translate(); return nullptr; }
}
PyObject* pause_workers(PyObject*, PyObject* args) {
    PyObject* obj; unsigned long long mask; int value;
    if (!PyArg_ParseTuple(args, "OKp", &obj, &mask, &value)) return nullptr;
    auto* m = mapping(obj); if (!m) return nullptr;
    if (mask & ~44ULL) { PyErr_SetString(PyExc_ValueError, "only cold WAL/OMS/snapshot may be paused"); return nullptr; }
    if (value) m->header().pause.value.fetch_or(mask, release);
    else m->header().pause.value.fetch_and(~mask, release);
    Py_RETURN_NONE;
}
PyObject* oms_begin(PyObject*, PyObject* args) {
    PyObject* obj; unsigned long long token;
    if (!PyArg_ParseTuple(args, "OK", &obj, &token)) return nullptr;
    auto* m = mapping(obj); if (!m) return nullptr;
    try {
        m->claim(3, token);
        m->header().oms_applied.value.store(0, release);
        m->header().stop.value.fetch_and(~8ULL, release);
        m->header().ready.value.fetch_or(8, release);
        Py_RETURN_NONE;
    } catch (...) { translate(); return nullptr; }
}
PyObject* oms_mark(PyObject*, PyObject* args) {
    PyObject* obj; unsigned long long token, seq;
    if (!PyArg_ParseTuple(args, "OKK", &obj, &token, &seq)) return nullptr;
    auto* m = mapping(obj); if (!m) return nullptr;
    auto& h = m->header();
    if (h.owners[3].value.load(acquire) != token || !token || seq < h.oms_applied.value.load(acquire) || seq > h.captured.value.load(acquire)) {
        PyErr_SetString(PyExc_ValueError, "invalid OMS prefix/owner"); return nullptr;
    }
    auto previous = h.oms_applied.value.load(relaxed);
    h.oms_applied.value.store(seq, release);
    auto trace = m->trace(3);
    if (seq > previous) trace.append(oms_apply, seq, trace.clock());
    Py_RETURN_NONE;
}
PyObject* oms_end(PyObject*, PyObject* args) {
    PyObject* obj; unsigned long long token;
    if (!PyArg_ParseTuple(args, "OK", &obj, &token)) return nullptr;
    auto* m = mapping(obj); if (!m) return nullptr;
    if (m->header().owners[3].value.load(acquire) == token) {
        m->header().ready.value.fetch_and(~8ULL, release); m->unclaim(3, token);
    }
    Py_RETURN_NONE;
}
PyObject* integrity_fault(PyObject*, PyObject* obj) {
    auto* m = mapping(obj); if (!m) return nullptr;
    m->header().fault.value.fetch_or(integrity, release); Py_RETURN_NONE;
}
PyObject* snapshot_begin(PyObject*, PyObject* args) {
    PyObject* obj; unsigned long long token;
    if (!PyArg_ParseTuple(args, "OK", &obj, &token)) return nullptr;
    auto* m = mapping(obj); if (!m) return nullptr;
    try {
        m->claim(9, token); auto& h = m->header();
        h.snapshot_applied.value.store(0, release); h.snapshot_fault.value.store(0, release);
        h.stop.value.fetch_and(~32ULL, release); h.ready.value.fetch_or(32, release);
        Py_RETURN_NONE;
    } catch (...) { translate(); return nullptr; }
}
PyObject* snapshot_mark(PyObject*, PyObject* args) {
    PyObject* obj; unsigned long long token, seq; int written;
    if (!PyArg_ParseTuple(args, "OKKp", &obj, &token, &seq, &written)) return nullptr;
    auto* m = mapping(obj); if (!m) return nullptr;
    auto& h = m->header(); auto& counter = written ? h.snapshot_written : h.snapshot_applied;
    auto bound = written ? h.snapshot_applied.value.load(acquire) : h.durable.value.load(acquire);
    if (!token || h.owners[9].value.load(acquire) != token || seq < counter.value.load(acquire) || seq > bound) {
        PyErr_SetString(PyExc_ValueError, "invalid snapshot prefix/owner"); return nullptr;
    }
    counter.value.store(seq, release); Py_RETURN_NONE;
}
PyObject* snapshot_end(PyObject*, PyObject* args) {
    PyObject* obj; unsigned long long token; int failed = 0;
    if (!PyArg_ParseTuple(args, "OK|p", &obj, &token, &failed)) return nullptr;
    auto* m = mapping(obj); if (!m) return nullptr;
    auto& h = m->header();
    if (token && h.owners[9].value.load(acquire) == token) {
        if (failed) h.snapshot_fault.value.store(1, release);
        h.ready.value.fetch_and(~32ULL, release); m->unclaim(9, token);
    }
    Py_RETURN_NONE;
}
PyObject* dump_trace(PyObject*, PyObject* obj) {
    auto* m = mapping(obj); if (!m) return nullptr;
    // Append-only entries become immutable before written is released; a failed worker may
    // leave a stale READY bit. The benchmark supervisor joins writers before exporting.
    auto* result = PyList_New(4); if (!result) return nullptr;
    for (unsigned lane = 0; lane < 4; ++lane) {
        auto& h = m->header().traces[lane]; auto trace = m->trace(lane);
        auto count = h.written.value.load(acquire);
        auto* rows = PyList_New(static_cast<Py_ssize_t>(count));
        if (!rows) { Py_DECREF(result); return nullptr; }
        for (std::size_t n = 0; n < count; ++n) {
            const auto& e = trace.at(n);
            auto* row = Py_BuildValue("(KKKKII)", e.timestamp, e.key, e.value, e.correlation, e.stage, e.producer);
            if (!row) { Py_DECREF(rows); Py_DECREF(result); return nullptr; }
            PyList_SET_ITEM(rows, static_cast<Py_ssize_t>(n), row);
        }
        auto* value = Py_BuildValue("{s:K,s:K,s:N}", "capacity", h.capacity,
                                  "dropped", h.dropped.value.load(acquire), "rows", rows);
        if (!value) { Py_DECREF(result); return nullptr; }
        PyList_SET_ITEM(result, lane, value);
    }
    return result;
}
PyObject* run_benchmark(PyObject*, PyObject* args) {
    PyObject* obj; unsigned count, rate, lanes; unsigned long long token, first, cbseq, deadline, drain;
    PyObject* priority = Py_False;
    PyObject* pool = Py_False;
    PyObject* highest = Py_False;
    PyObject* efficient = Py_False;
    PyObject* probe = Py_False;
    unsigned long long owner_mask{}, driver_mask{};
    if (!PyArg_ParseTuple(args, "OKIIKKIKK|O!O!O!O!O!KK", &obj, &token, &count, &rate, &first, &cbseq,
                          &lanes, &deadline, &drain, &PyBool_Type, &priority, &PyBool_Type, &pool,
                          &PyBool_Type, &highest, &PyBool_Type, &efficient, &PyBool_Type, &probe, &owner_mask, &driver_mask)) return nullptr;
    if ((owner_mask || driver_mask) && probe != Py_True) {
        PyErr_SetString(PyExc_ValueError, "CPU masks require a short 500k probe");
        return nullptr;
    }
    if (probe == Py_True && (rate != 500000 || count > 10000)) {
        PyErr_SetString(PyExc_ValueError, "priority 15 is limited to a short 500k probe");
        return nullptr;
    }
    const bool driver_above_normal = priority == Py_True;
    const bool driver_pool = pool == Py_True;
    const bool driver_highest = highest == Py_True;
    const bool efficiency_pools = efficient == Py_True;
    auto* m = mapping(obj); if (!m) return nullptr;
    try {
        BenchResult result;
        {
            AllowThreads unlocked;
            result = benchmark(*m, token, count, rate, first, cbseq, lanes, deadline, drain,
                               BenchDrain::full, {}, driver_above_normal, driver_pool, driver_highest, efficiency_pools,
                               probe == Py_True, owner_mask, driver_mask);
        }
        auto* rows = PyList_New(static_cast<Py_ssize_t>(result.samples.size())); if (!rows) return nullptr;
        for (std::size_t n = 0; n < result.samples.size(); ++n) {
            const auto& s = result.samples[n];
            auto* row = Py_BuildValue("(KKKKKKKKKis)", s.sequence, s.producer, s.scheduled, s.attempt, s.reply,
                                     s.callback_enter, s.callback_seen, s.reply_kind, s.callback_pushed,
                                     int(s.pushed), s.reason.data());
            if (!row) { Py_DECREF(rows); return nullptr; }
            PyList_SET_ITEM(rows, static_cast<Py_ssize_t>(n), row);
        }
        return Py_BuildValue("{s:N,s:K,s:K,s:K,s:K,s:K,s:K,s:O}", "rows", rows,
            "begin_ns", result.begin, "hot_end_ns", result.hot_end, "end_ns", result.end,
            "callback_sequence", result.callback_sequence, "errors", result.errors,
            "clock_min_step_ns", result.clock_step, "settled", result.settled ? Py_True : Py_False);
    } catch (...) { translate(); return nullptr; }
}
PyObject* clock_ns(PyObject*, PyObject*) { return PyLong_FromUnsignedLongLong(monotonic_ns()); }
PyMethodDef methods[] = {
    {"oms_waiter", create_waiter, METH_VARARGS, nullptr}, {"oms_wait", wait_oms, METH_O, nullptr},
    {"snapshot_begin", snapshot_begin, METH_VARARGS, nullptr},
    {"snapshot_mark", snapshot_mark, METH_VARARGS, nullptr},
    {"snapshot_end", snapshot_end, METH_VARARGS, nullptr},
    {"benchmark", run_benchmark, METH_VARARGS, nullptr}, {"trace_dump", dump_trace, METH_O, nullptr},
    {"clock_ns", clock_ns, METH_NOARGS, nullptr},
    {"open", open_mapping, METH_VARARGS, nullptr}, {"roundtrip", roundtrip, METH_O, nullptr},
    {"push", push, METH_VARARGS, nullptr}, {"take", take, METH_VARARGS, nullptr},
    {"info", info, METH_O, nullptr}, {"claim", claim, METH_VARARGS, nullptr},
    {"unclaim", unclaim, METH_VARARGS, nullptr},
    {"probe_pool_masks", probe_masks, METH_VARARGS, nullptr},
    {"probe_topology", probe_layout, METH_NOARGS, nullptr},
    {"efficiency_pool_masks", efficient_masks, METH_NOARGS, nullptr},
    {"owner_pool_mask", pool_mask, METH_NOARGS, nullptr},
    {"offline_owner", create_owner, METH_VARARGS, nullptr}, {"owner_step", step_owner, METH_O, nullptr},
    {"owner_run", run_owner, METH_O, nullptr}, {"stop", stop, METH_VARARGS, nullptr},
    {"capture", create_capture, METH_VARARGS, nullptr}, {"capture_step", step_capture, METH_VARARGS, nullptr},
    {"capture_run", run_capture, METH_O, nullptr}, {"wal", create_wal, METH_VARARGS, nullptr},
    {"wal_step", step_wal, METH_VARARGS, nullptr}, {"wal_run", run_wal, METH_O, nullptr},
    {"pause", pause_workers, METH_VARARGS, nullptr}, {"oms_begin", oms_begin, METH_VARARGS, nullptr},
    {"oms_mark", oms_mark, METH_VARARGS, nullptr}, {"oms_end", oms_end, METH_VARARGS, nullptr},
    {"integrity_fault", integrity_fault, METH_O, nullptr},
    {nullptr, nullptr, 0, nullptr}
};
PyModuleDef module = {PyModuleDef_HEAD_INIT, "_dual_v2", "C++20 dual-channel v2", -1, methods};
}
PyMODINIT_FUNC PyInit__dual_v2() { return PyModule_Create(&module); }
