module CID : Rapper.CUSTOM with type t = Cid.t = struct
  type t = Cid.t

  let t =
    let encode cid =
      try Ok (Cid.to_string cid) with e -> Error (Printexc.to_string e)
    in
    Caqti_type.(custom ~encode ~decode:Cid.of_string string)
end

module Blob : Rapper.CUSTOM with type t = bytes = struct
  type t = bytes

  let t =
    let encode blob =
      try Ok (Bytes.to_string blob) with e -> Error (Printexc.to_string e)
    in
    let decode blob =
      try Ok (Bytes.of_string blob) with e -> Error (Printexc.to_string e)
    in
    Caqti_type.(custom ~encode ~decode string)
end

(* unlike Blob, which sqlite stores as text *)
module Octets : Rapper.CUSTOM with type t = bytes = struct
  type t = bytes

  let t =
    Caqti_type.(
      custom
        ~encode:(fun data -> Ok (Bytes.to_string data))
        ~decode:(fun data -> Ok (Bytes.of_string data))
        octets )
end

module Json : Rapper.CUSTOM with type t = Yojson.Safe.t = struct
  type t = Yojson.Safe.t

  let t =
    let encode json =
      try Ok (Yojson.Safe.to_string json ~std:true)
      with e -> Error (Printexc.to_string e)
    in
    let decode json =
      try Ok (Yojson.Safe.from_string json)
      with e -> Error (Printexc.to_string e)
    in
    Caqti_type.(custom ~encode ~decode string)
end
