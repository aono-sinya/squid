module Squid.Drill.Protocol

open System
open System.Net
open System.Text.Json
open System.Text.Json.Serialization
open Squid.Cluster

// These messages travel only over the child's stdio or a verified SSH session.
// No network-facing administration endpoint is added to Squid.
type Diagnostics =
    { Role: string
      Committed: int64
      Lag: int64
      NoQuorum: int64
      Unknown: int64
      Rejected: int64
      Timeouts: int64
      Events: string[]
      Missed: int64 }

type Packet =
    { Op: string
      Slot: int
      Run: Guid
      Addresses: IPEndPoint[]
      Pins: string[]
      Config: ClusterMembership
      Reports: MemberProgress[]
      Id: Guid
      Fresh: bool
      RetireOld: bool
      Stock: int
      Orders: Guid[]
      Total: int
      Applied: int64
      Receipts: int
      Diagnostics: Diagnostics
      Denied: int }

let packet op =
    { Op = op; Slot = -1; Run = Guid.Empty; Addresses = [||]; Pins = [||]
      Config = Unchecked.defaultof<_>; Reports = [||]; Id = Guid.Empty
      Fresh = false; RetireOld = false; Stock = -1; Orders = [||]
      Total = 0; Applied = 0L; Receipts = 0; Denied = 0; Diagnostics = Unchecked.defaultof<_> }

let private options =
    let opts = JsonSerializerOptions(DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)
    opts.Converters.Add(
        { new JsonConverter<IPEndPoint>() with
            override _.Write(writer, address, _) = writer.WriteStringValue(address.ToString())
            override _.Read(reader, _, _) = IPEndPoint.Parse(reader.GetString()) })
    opts

let encode (msg: Packet) = JsonSerializer.Serialize(msg, options)
let decode (line: string) = JsonSerializer.Deserialize<Packet>(line, options)
let sku = "drill"
let quantity = 1
let initial = 10
let renewedSlot = 2

let localBackupPath (run: Guid) = IO.Path.GetFullPath(IO.Path.Combine(".squid-drill", string run + ".backup"))
