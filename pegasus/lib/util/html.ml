module type Template = sig
  type props

  val props_of_json : Yojson.Basic.t -> props

  val props_to_json : props -> Yojson.Basic.t

  val makeProps : props:props -> unit -> < props: props > Js.t

  val make : ?key:string -> < props: props > Js.t -> React.element
end

(* /public is served with max-age=86400, which browsers and any CDN in front of
   the PDS honour, so a deploy could keep serving the old client for a day.
   the server sets these at startup to URLs carrying a hash of the file. *)
let client_script = ref "/public/client.js"

let stylesheet = ref "/public/index.css"

(* json for use inside a <script>, where the html parser would otherwise act on
   any tags in it. "<" can only appear within json strings *)
let script_json json =
  Yojson.Basic.to_string json
  |> String.split_on_char '<' |> String.concat "\\u003c"

let render_page ?status ?title (type props)
    (template : (module Template with type props = props)) ~props =
  let module Template = (val template : Template with type props = props) in
  let props_json = Template.props_to_json props |> script_json in
  let page_data = Printf.sprintf "window.__PAGE__ = {props: %s};" props_json in
  let app = Template.make (Template.makeProps ~props ()) in
  let page =
    Frontend.Layout.make ?title ~favicon:Env.favicon_url ~stylesheet:!stylesheet
      ~children:app ()
  in
  Http_.stream ?status
    ~headers:[("Content-Type", "text/html")]
    (fun stream ->
      [%lwt
        let html, subscribe =
          ReactServerDOM.render_html ~skipRoot:false
            ~bootstrapScriptContent:page_data ~bootstrapScripts:[!client_script]
            page
        in
        [%lwt
          let () = Dream.write stream html in
          [%lwt
            let () = Dream.flush stream in
            [%lwt
              let () =
                subscribe (fun chunk ->
                    [%lwt
                      let () = Dream.write stream chunk in
                      Dream.flush stream] )
              in
              Dream.flush stream]]]] )

let make_data_uri ~mimetype ~data =
  let base64_data = data |> Bytes.to_string |> Base64.encode_string in
  Printf.sprintf "data:%s;base64,%s" mimetype base64_data
