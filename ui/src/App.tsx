import { useCallback, useEffect, useRef, useState } from "react";
import { getVersion } from "@tauri-apps/api/app";
import { invoke } from "@tauri-apps/api/core";
import { Button } from "./components/ui/button";
import { Input } from "./components/ui/input";
import { Card, CardContent, CardHeader, CardTitle, CardDescription } from "./components/ui/card";
import { Label } from "./components/ui/label";
import { Badge } from "./components/ui/badge";
import { Table, TableHeader, TableBody, TableRow, TableHead, TableCell } from "./components/ui/table";
import { Separator } from "./components/ui/separator";
import { Toaster } from "./components/ui/sonner";
import { toast } from "sonner";
import { cn } from "./lib/utils";

type PeerInfo = { node_id: string; ip: string | null; status: "Active" | "Idle" | "Disconnected" };
type Phase = "Disconnected" | "Searching" | "AcquiringIp" | "Connected";
type NetworkStatus = {
  id: string;
  name: string;
  has_password: boolean;
  enabled: boolean;
  node_id: string;
  phase: Phase;
  ip: string | null;
  error: string | null;
  peers: PeerInfo[];
};
type AutostartStatus = { supported: boolean; enabled: boolean };

const REFRESH_MS = 2000;

const PHASE_LABEL: Record<Phase, string> = {
  Disconnected: "Disconnected",
  Searching: "Looking for peers…",
  AcquiringIp: "Acquiring IP…",
  Connected: "Connected",
};

const ACTIVE_BADGE = "border-emerald-500/40 text-emerald-400 bg-emerald-500/10";

async function copy(text: string, what: string) {
  try {
    await navigator.clipboard.writeText(text);
    toast.success(`Copied ${what}`);
  } catch (e) {
    toast.error(String(e));
  }
}

function CopyButton({ text, what }: { text: string; what: string }) {
  return (
    <Button
      variant="outline"
      size="sm"
      className="h-6 px-2 text-[10px]"
      aria-label={`Copy ${what}`}
      onClick={() => copy(text, what)}
    >
      copy
    </Button>
  );
}

export default function App() {
  const [networks, setNetworks] = useState<NetworkStatus[] | null>(null);
  const [autostart, setAutostart] = useState<AutostartStatus | null>(null);
  const [savingAutostart, setSavingAutostart] = useState(false);
  const [version, setVersion] = useState("");

  const refresh = useCallback(async () => {
    try {
      setNetworks(await invoke<NetworkStatus[]>("list_networks"));
    } catch (e) {
      console.error(e);
    }
  }, []);

  useEffect(() => {
    refresh();
    const t = setInterval(refresh, REFRESH_MS);
    return () => clearInterval(t);
  }, [refresh]);

  useEffect(() => {
    getVersion().then(setVersion).catch(console.error);
    invoke<AutostartStatus>("get_autostart").then(setAutostart).catch((e) => toast.error(String(e)));
  }, []);

  const toggleAutostart = async (enabled: boolean) => {
    setSavingAutostart(true);
    try {
      await invoke("set_autostart", { enabled });
      setAutostart((a) => a && { ...a, enabled });
    } catch (e) {
      toast.error(`Could not change autostart: ${e}`);
    } finally {
      setSavingAutostart(false);
    }
  };

  return (
    <div className="dark min-h-screen w-full bg-background text-foreground antialiased">
      <Toaster
        position="bottom-right"
        richColors
        closeButton
        offset={8}
        gap={6}
        toastOptions={{
          duration: 2000,
          classNames: {
            toast: "px-2 py-1",
            title: "text-xs",
            description: "text-[11px]",
          },
        }}
      />
      <div className="mx-auto w-full max-w-4xl p-6 flex flex-col gap-6">
        <header className="flex items-center justify-between gap-4">
          <div className="flex flex-col">
            <h1 className="font-semibold tracking-tight text-xl">iroh-lan</h1>
            <span className="text-xs text-muted-foreground">have a lan party with iroh</span>
          </div>
          {autostart?.supported && (
            <label className="flex items-center gap-2 text-xs cursor-pointer">
              <input
                type="checkbox"
                className="size-4 accent-emerald-500"
                checked={autostart.enabled}
                disabled={savingAutostart}
                onChange={(e) => toggleAutostart(e.target.checked)}
              />
              Reconnect when I turn on this computer
            </label>
          )}
        </header>
        <Separator />

        <AddNetwork onAdded={refresh} startOpen={networks?.length === 0} />

        {networks && networks.length > 0 && (
          <section className="flex flex-col gap-3">
            <h2 className="text-sm font-medium tracking-wide uppercase text-muted-foreground">My networks</h2>
            {networks.map((n) => (
              <NetworkCard key={n.id} network={n} onChanged={refresh} />
            ))}
          </section>
        )}

        <p className="text-[11px] text-muted-foreground leading-relaxed">
          Closing this window keeps your networks connected. Use the tray icon to open it again or to quit.
          All peers must use the same version of iroh-lan{version && ` (this is ${version})`}.
        </p>
      </div>
    </div>
  );
}

function AddNetwork({ onAdded, startOpen }: { onAdded: () => Promise<void>; startOpen: boolean }) {
  const [open, setOpen] = useState(false);
  const [name, setName] = useState("");
  const [password, setPassword] = useState("");
  const [saving, setSaving] = useState(false);
  const visible = open || startOpen;

  const submit = async (e: React.FormEvent) => {
    e.preventDefault();
    setSaving(true);
    try {
      await invoke("add_network", { name, password });
      setName("");
      setPassword("");
      setOpen(false);
    } catch (e) {
      toast.error(String(e));
    } finally {
      await onAdded();
      setSaving(false);
    }
  };

  if (!visible) {
    return (
      <Button className="self-start" onClick={() => setOpen(true)}>
        Add network
      </Button>
    );
  }

  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-lg">Add network</CardTitle>
        <CardDescription>
          Create a network or join an existing one. Everyone using the same name and password ends up in the same network.
        </CardDescription>
      </CardHeader>
      <CardContent>
        <form className="grid gap-4" onSubmit={submit}>
          <div className="grid gap-4 sm:grid-cols-2">
            <div className="grid gap-2">
              <Label htmlFor="networkName">Network name</Label>
              <Input id="networkName" placeholder="lan-party" value={name} onChange={(e) => setName(e.target.value)} autoFocus />
            </div>
            <div className="grid gap-2">
              <Label htmlFor="password">Password (optional)</Label>
              <Input id="password" type="password" placeholder="••••••" value={password} onChange={(e) => setPassword(e.target.value)} />
            </div>
          </div>
          <div className="flex justify-end gap-2">
            {!startOpen && (
              <Button type="button" variant="outline" onClick={() => setOpen(false)}>
                Cancel
              </Button>
            )}
            <Button type="submit" disabled={!name.trim() || saving}>
              {saving ? "Saving…" : "Save and connect"}
            </Button>
          </div>
        </form>
      </CardContent>
    </Card>
  );
}

function NetworkCard({ network, onChanged }: { network: NetworkStatus; onChanged: () => Promise<void> }) {
  const [busy, setBusy] = useState(false);
  const [confirmRemove, setConfirmRemove] = useState(false);
  const confirmTimer = useRef<number | undefined>(undefined);
  useEffect(() => () => clearTimeout(confirmTimer.current), []);

  const { phase } = network;
  const running = phase !== "Disconnected";
  const online = network.peers.filter((p) => p.status === "Active").length;

  const run = async (command: string) => {
    setBusy(true);
    try {
      await invoke(command, { id: network.id });
    } catch (e) {
      toast.error(String(e));
    } finally {
      await onChanged();
      setBusy(false);
    }
  };

  const remove = () => {
    clearTimeout(confirmTimer.current);
    if (confirmRemove) {
      setConfirmRemove(false);
      run("remove_network");
      return;
    }
    setConfirmRemove(true);
    confirmTimer.current = window.setTimeout(() => setConfirmRemove(false), 4000);
  };

  const copyPassword = async () => {
    try {
      await copy(await invoke<string>("network_password", { id: network.id }), "password");
    } catch (e) {
      toast.error(String(e));
    }
  };

  return (
    <Card className="py-4 gap-4">
      <div className="px-4 flex flex-wrap items-center gap-3">
        <span
          className={cn(
            "size-2 rounded-full shrink-0",
            phase === "Connected" ? "bg-emerald-500" : running ? "dot-pulse-green" : "bg-muted-foreground/40"
          )}
        />
        <div className="flex flex-col min-w-0 flex-1">
          <span className="font-medium truncate" title={network.name}>{network.name}</span>
          <span className="text-xs text-muted-foreground">
            {busy ? "Working…" : PHASE_LABEL[phase]}
            {phase === "Connected" && ` · ${online} of ${network.peers.length} peers online`}
          </span>
        </div>
        {network.ip && (
          <div className="flex items-center gap-2">
            <span className={cn("font-mono text-xs", phase !== "Connected" && "opacity-50")}>{network.ip}</span>
            <CopyButton text={network.ip} what="IP" />
          </div>
        )}
        <Button
          variant={running ? "outline" : "default"}
          size="sm"
          disabled={busy}
          onClick={() => run(running ? "disconnect_network" : "connect_network")}
        >
          {running ? "Disconnect" : "Connect"}
        </Button>
      </div>

      {network.error && <p className="px-4 text-xs text-destructive break-words">{network.error}</p>}

      {running && network.peers.length > 0 && (
        <Table className="table-fixed">
          <TableHeader>
            <TableRow>
              <TableHead className="w-[190px] pl-4">IP</TableHead>
              <TableHead>Endpoint ID</TableHead>
              <TableHead className="w-[120px] pr-4 text-right">Status</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {network.peers.map((p) => (
              <TableRow key={p.node_id}>
                <TableCell className="pl-4 font-mono text-xs">
                  <div className="flex items-center gap-2">
                    <span>{p.ip ?? "no IP yet"}</span>
                    {p.ip && <CopyButton text={p.ip} what="IP" />}
                  </div>
                </TableCell>
                <TableCell className="font-mono text-[10px] opacity-70 truncate" title={p.node_id}>{p.node_id}</TableCell>
                <TableCell className="pr-4 text-right">
                  <Badge variant="outline" className={cn("text-[10px]", p.status === "Active" && ACTIVE_BADGE)}>
                    {p.status}
                  </Badge>
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      )}

      <div className="px-4 flex flex-wrap items-center gap-2 text-[11px] text-muted-foreground">
        <Button variant="ghost" size="sm" className="h-6 px-2 text-[11px]" onClick={() => copy(network.name, "network name")}>
          Copy name
        </Button>
        {network.has_password && (
          <Button variant="ghost" size="sm" className="h-6 px-2 text-[11px]" onClick={copyPassword}>
            Copy password
          </Button>
        )}
        <Button
          variant={confirmRemove ? "destructive" : "ghost"}
          size="sm"
          className="h-6 px-2 text-[11px] ml-auto"
          disabled={busy}
          onClick={remove}
        >
          {confirmRemove ? "Click again to remove" : "Remove"}
        </Button>
      </div>
    </Card>
  );
}
