//! Process-wide V8 setup and the array buffer allocator with a budget.
use std::ffi::c_void;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Once};

/// V8 flags of every sandbox (V8 ignores every flag after an unknown one and
/// says so on stderr: check it after an upgrade):
/// - no `%` natives syntax, no `gc()` (V8 defaults, made explicit);
/// - JIT on: `--jitless` would cost most of the speed we came for;
/// - `--single-threaded`: no background tasks (concurrent marking and
///   sweeping, parallel GC phases, concurrent TurboFan/Sparkplug
///   compilation), and no worker pool in the platform ([`init_v8`]). That
///   work then runs on the worker thread, whose CPU clock is what `cpu_ms`
///   measures, so a guest cannot push its cost onto threads the watchdog
///   does not see (see the README, "Limits and codes");
/// - `--initial-heap-size=128 --min-semi-space-size=8`: a larger starting
///   heap, so a typical backtest triggers fewer synchronous collections
///   (walletBacktest via the service: ~79 ms -> ~67 ms, for ~70 MiB more
///   sandbox RSS). The execution's heap limit is unchanged.
///
/// WebAssembly is refused per isolate ([`deny_wasm`]) and its global removed.
pub const V8_FLAGS: &str = "--no-allow-natives-syntax --no-expose-gc --single-threaded \
     --initial-heap-size=128 --min-semi-space-size=8";

/// Refuses every WebAssembly compilation (not decided yet, see `docs/FUNRUN_V2.md`).
///
/// # Safety
/// Called by V8 only (`Isolate::set_allow_wasm_code_generation_callback`).
pub unsafe extern "C" fn deny_wasm(
    _context: v8::Local<v8::Context>,
    _source: v8::Local<v8::String>,
) -> bool {
    false
}

static INIT: Once = Once::new();

/// Initializes V8 once per process, with a platform without a worker pool
/// (it requires `--single-threaded`, see [`V8_FLAGS`]): every V8 job runs on
/// the thread that asked for it, the worker thread of the execution. Call it
/// before the seccomp filter.
pub fn init_v8() {
    INIT.call_once(|| {
        v8::V8::set_flags_from_string(V8_FLAGS);
        let platform = v8::new_single_threaded_default_platform(false).make_shared();
        v8::V8::initialize_platform(platform);
        v8::V8::initialize();
    });
}

/// Budget of `ArrayBuffer` memory of one isolate. V8 does not count array
/// buffer contents in its heap limit, so without this a guest could allocate
/// `new ArrayBuffer(2 ** 31)` many times. Over budget, allocation returns
/// null and the guest gets a catchable `RangeError`.
pub struct BufferBudget {
    used: AtomicUsize,
    limit: usize,
}

impl BufferBudget {
    pub fn used(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }

    /// Charges `len` bytes; `false` (nothing charged) when over the limit.
    pub fn reserve(&self, len: usize) -> bool {
        let mut used = self.used.load(Ordering::Relaxed);
        loop {
            let Some(next) = used.checked_add(len).filter(|n| *n <= self.limit) else {
                return false;
            };
            match self
                .used
                .compare_exchange_weak(used, next, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => return true,
                Err(actual) => used = actual,
            }
        }
    }

    pub fn release(&self, len: usize) {
        self.used.fetch_sub(len, Ordering::Relaxed);
    }
}

/// Owner of the memory of a [`charged_backing_store`] until V8 frees it.
struct Charged<T> {
    _data: Vec<T>,
    budget: Arc<BufferBudget>,
    bytes: usize,
}

unsafe extern "C" fn release_charged<T>(_data: *mut c_void, _len: usize, holder: *mut c_void) {
    // SAFETY: `holder` is the `Box::into_raw` of `charged_backing_store`,
    // and V8 calls the deleter exactly once.
    let holder = unsafe { Box::from_raw(holder as *mut Charged<T>) };
    holder.budget.release(holder.bytes);
}

/// A backing store over `data` without copying it, charged to `budget` (the
/// buffer budget of the isolate) until V8 frees it, like every `ArrayBuffer`
/// the guest allocates. `None` (nothing charged) when over budget.
pub fn charged_backing_store<T: Copy + Send + 'static>(
    budget: &Arc<BufferBudget>,
    mut data: Vec<T>,
) -> Option<v8::SharedRef<v8::BackingStore>> {
    let len = std::mem::size_of_val(&data[..]);
    let bytes = data.capacity() * std::mem::size_of::<T>();
    if !budget.reserve(bytes) {
        return None;
    }
    // Moving the `Vec` into the box does not move its heap buffer.
    let ptr = data.as_mut_ptr() as *mut c_void;
    let holder = Box::into_raw(Box::new(Charged {
        _data: data,
        budget: budget.clone(),
        bytes,
    }));
    // SAFETY: `ptr..ptr + len` stays valid until the deleter drops `holder`.
    let store = unsafe {
        v8::ArrayBuffer::new_backing_store_from_ptr(
            ptr,
            len,
            release_charged::<T>,
            holder as *mut c_void,
        )
    };
    Some(store.make_shared())
}

unsafe extern "C" fn budget_allocate(budget: &BufferBudget, len: usize) -> *mut c_void {
    if !budget.reserve(len) {
        return std::ptr::null_mut();
    }
    // SAFETY: calloc with any size is sound; null is handled by V8.
    let ptr = unsafe { libc::calloc(len.max(1), 1) };
    if ptr.is_null() {
        budget.release(len);
    }
    ptr
}

unsafe extern "C" fn budget_allocate_uninitialized(
    budget: &BufferBudget,
    len: usize,
) -> *mut c_void {
    if !budget.reserve(len) {
        return std::ptr::null_mut();
    }
    // SAFETY: as above.
    let ptr = unsafe { libc::malloc(len.max(1)) };
    if ptr.is_null() {
        budget.release(len);
    }
    ptr
}

unsafe extern "C" fn budget_free(budget: &BufferBudget, data: *mut c_void, len: usize) {
    // SAFETY: `data` came from budget_allocate*.
    unsafe { libc::free(data) };
    budget.release(len);
}

unsafe extern "C" fn budget_drop(budget: *const BufferBudget) {
    // SAFETY: the handle is the `Arc::into_raw` of `buffer_allocator`.
    drop(unsafe { Arc::from_raw(budget) });
}

static BUDGET_VTABLE: v8::RustAllocatorVtable<BufferBudget> = v8::RustAllocatorVtable {
    allocate: budget_allocate,
    allocate_uninitialized: budget_allocate_uninitialized,
    free: budget_free,
    drop: budget_drop,
};

/// An allocator for one isolate and a handle to read its usage.
pub fn buffer_allocator(limit: usize) -> (v8::UniqueRef<v8::Allocator>, Arc<BufferBudget>) {
    let budget = Arc::new(BufferBudget {
        used: AtomicUsize::new(0),
        limit,
    });
    let handle = Arc::into_raw(budget.clone());
    // SAFETY: the vtable is 'static and the handle stays alive until `drop`.
    let allocator = unsafe { v8::new_rust_allocator(handle, &BUDGET_VTABLE) };
    (allocator, budget)
}
