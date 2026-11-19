//! Adapt JavaScript policy signals to existing async gates and native nudges.

use alloc::string::String;
use js_sys::Function;
use wasm_bindgen::prelude::*;

use super::{JsPolicy, ephemeral::JsEphemeralPolicy};

#[wasm_bindgen(typescript_custom_section)]
const TYPES: &str = r#"
export interface SyncRule {
    readonly access: boolean;
    /** Explicit per-document upstream override; omission uses dial direction. */
    readonly announce?: boolean;
}
export interface SyncRuleSignal {
    readonly value: SyncRule;
    subscribe(listener: (rule: SyncRule) => void): () => void;
}
export type SyncPolicy = (id: SedimentreeId, peer: PeerId) => SyncRuleSignal | Promise<SyncRuleSignal>;
"#;

#[wasm_bindgen(inline_js = r#"
export function makePolicySignals(resolve) {
    const scopes = new Map();
    const apply = (value, then) => value instanceof Promise ? value.then(then) : then(value);
    function currentRule(signal) {
        if (typeof signal?.subscribe !== 'function') throw new TypeError('Expected a sync rule signal');
        const { access, announce } = signal.value;
        if (typeof access !== 'boolean' || (announce !== undefined && typeof announce !== 'boolean')) {
            throw new TypeError('Invalid sync rule');
        }
        return { access, announce };
    }
    const allowed = (tree, peer) => apply(rule(tree, peer), r => r.access);
    const safely = callback => {
        try { return Promise.resolve(callback()); }
        catch (error) { return Promise.reject(error); }
    };
    function cleanup(tree, scope) {
        scopes.delete(tree);
        for (const entry of scope.entries.values()) {
            try { entry.stop?.(); }
            catch (error) { console.warn('Could not unsubscribe policy signal', error); }
        }
        scope.entries.clear();
        scope.listeners.clear();
    }
    function rule(tree, peer) {
        const scope = scopes.get(tree);
        if (!scope) return apply(resolve(tree, peer), currentRule);
        const known = scope.entries.get(peer);
        if (known) return apply(known.signal, currentRule);
        const entry = {};
        function attach(signal) {
            if (scopes.get(tree) !== scope || scope.entries.get(peer) !== entry) return signal;
            // The rule is read only after the listener is installed.
            const stop = signal.subscribe(() => {
                if (scopes.get(tree) === scope) scope.listeners.values().next().value?.();
            });
            if (typeof stop !== 'function') throw new TypeError('Expected a sync rule unsubscribe function');
            if (scopes.get(tree) === scope) entry.stop = stop;
            else stop();
            return signal;
        }
        const signal = resolve(tree, peer);
        if (scopes.get(tree) !== scope) return apply(signal, currentRule);
        scope.entries.set(peer, entry);
        try {
            if (signal instanceof Promise) {
                entry.signal = signal.then(attach).catch(error => {
                    if (scope.entries.get(peer) === entry) scope.entries.delete(peer);
                    throw error;
                });
            } else {
                entry.signal = signal;
                attach(signal);
            }
            return apply(entry.signal, currentRule);
        } catch (error) {
            scope.entries.delete(peer);
            throw error;
        }
    }
    const guard = (tree, peer, next) => safely(() => apply(allowed(tree, peer), access => {
        if (!access) throw new Error('Sync policy denied document access');
        return next();
    }));
    const filter = (items, check) => safely(() => {
        const approvals = items.map(item => {
            try {
                const access = check(item);
                return access instanceof Promise ? access.catch(() => false) : access;
            } catch { return false; }
        });
        if (approvals.every(access => typeof access === 'boolean')) {
            return items.filter((_, i) => approvals[i]);
        }
        return Promise.all(approvals).then(result => items.filter((_, i) => result[i]));
    });
    return {
        retain(tree, listener) {
            if (!scopes.has(tree)) scopes.set(tree, { listeners: new Set(), entries: new Map() });
            const scope = scopes.get(tree);
            scope.listeners.add(listener);
            return () => {
                if (scopes.get(tree) !== scope) return;
                scope.listeners.delete(listener);
                if (!scope.listeners.size) cleanup(tree, scope);
            };
        },
        dispose() {
            for (const [tree, scope] of scopes) cleanup(tree, scope);
        },
        storage(base) {
            return {
                authorizeConnect: peer => base ? base.authorizeConnect(peer) : Promise.resolve(),
                authorizeFetch: (peer, tree) => guard(tree, peer, () => base?.authorizeFetch(peer, tree)),
                authorizePut: (peer, author, tree) => guard(tree, peer, () => base?.authorizePut(peer, author, tree)),
                filterAuthorizedFetch: (peer, trees) => {
                    const selected = filter(trees, tree => allowed(tree, peer));
                    return base ? selected.then(ids => base.filterAuthorizedFetch(peer, ids)
                        .then(allowed => ids.filter(id => allowed.includes(id)))) : selected;
                },
                announce: (peer, tree) => apply(rule(tree, peer), r => {
                    if (r.access !== true || r.announce === false) return false;
                    const override = base?.announce?.(peer, tree);
                    return apply(override, value => value === false ? false : r.announce ?? value);
                }),
            };
        },
        ephemeral(base) {
            return {
                authorizeSubscribe: (peer, tree) => guard(tree, peer, () => base?.authorizeSubscribe(peer, tree)),
                authorizePublish: (peer, tree) => guard(tree, peer, () => base?.authorizePublish(peer, tree)),
                filterAuthorizedSubscribers: (tree, peers) => {
                    const selected = filter(peers, peer => allowed(tree, peer));
                    return base ? selected.then(ids => base.filterAuthorizedSubscribers(tree, ids)
                        .then(allowed => ids.filter(id => allowed.includes(id)))) : selected;
                },
            };
        },
    };
}
"#)]
extern "C" {
    pub(crate) type JsPolicySignals;

    #[wasm_bindgen(js_name = makePolicySignals)]
    pub(crate) fn make_policy_signals(resolve: Function) -> JsPolicySignals;

    #[wasm_bindgen(method)]
    pub(crate) fn storage(this: &JsPolicySignals, base: JsValue) -> JsPolicy;

    #[wasm_bindgen(method)]
    pub(crate) fn ephemeral(this: &JsPolicySignals, base: JsValue) -> JsEphemeralPolicy;

    #[wasm_bindgen(method)]
    fn retain(this: &JsPolicySignals, tree: String, listener: &Function) -> Function;

    #[wasm_bindgen(method)]
    pub(crate) fn dispose(this: &JsPolicySignals);
}

pub(crate) struct PolicyWatch {
    stop: Function,
    _listener: Closure<dyn Fn()>,
}

impl PolicyWatch {
    pub(crate) fn new(
        signals: &JsPolicySignals,
        tree: String,
        callback: impl Fn() + 'static,
    ) -> Self {
        let listener = Closure::new(callback);
        let stop = signals.retain(tree, listener.as_ref().unchecked_ref());
        Self {
            stop,
            _listener: listener,
        }
    }
}

impl Drop for PolicyWatch {
    fn drop(&mut self) {
        drop(self.stop.call0(&JsValue::UNDEFINED));
    }
}
