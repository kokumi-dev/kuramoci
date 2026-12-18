use crate::support::{Kuramoci, agent};

/// end-1, "Determining Support".
#[test]
fn v2_answers_200() {
    let kuramoci = Kuramoci::start(&[]);
    let agent = agent();
    let get = agent.get(kuramoci.url("/v2/")).call().expect("GET /v2/");
    assert_eq!(get.status(), 200);
    let head = agent.head(kuramoci.url("/v2/")).call().expect("HEAD /v2/");
    assert_eq!(head.status(), 200);
}

#[test]
fn paths_outside_the_api_answer_404() {
    let kuramoci = Kuramoci::start(&[]);
    let agent = agent();
    for path in ["/", "/v2", "/v3/"] {
        let response = agent.get(kuramoci.url(path)).call().expect(path);
        assert_eq!(response.status(), 404, "{path}");
    }
}
