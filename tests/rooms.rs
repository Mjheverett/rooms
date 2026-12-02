mod support;

use support::cluster::Cluster;

#[tokio::test(flavor = "multi_thread")]
async fn members_of_a_room_see_each_others_messages() {
    let cluster = Cluster::start(1).await;
    let mut ana = cluster.node(0).guest("Ana").await.join().await;
    let mut bo = cluster.node(0).guest("Bo").await.join().await;
    assert_eq!(ana.room, bo.room);

    ana.send("hi").await;

    bo.expect_message("Ana", "hi").await;
    ana.expect_message("Ana", "hi").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn join_opens_a_new_room_when_every_room_is_full() {
    let cluster = Cluster::start_with(1, &[("ROOM_CAPACITY", "2")]).await;
    let node = cluster.node(0);
    let mut ana = node.guest("Ana").await.join().await;
    let mut bo = node.guest("Bo").await.join().await;
    let mut cy = node.guest("Cy").await.join().await;

    assert_eq!(ana.room, bo.room);
    assert_ne!(cy.room, ana.room);

    cy.send("anyone?").await;
    cy.expect_message("Cy", "anyone?").await;
    ana.expect_no_message().await;
    bo.expect_no_message().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_socket_needs_a_guest_identity() {
    let cluster = Cluster::start(1).await;
    let ana = cluster.node(0).guest("Ana").await.join().await;

    assert_eq!(cluster.node(0).browser().connect_to(&ana.room).await, Err(401));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_socket_needs_a_place_in_that_room() {
    let cluster = Cluster::start_with(1, &[("ROOM_CAPACITY", "1")]).await;
    let ana = cluster.node(0).guest("Ana").await.join().await;
    let bo = cluster.node(0).guest("Bo").await;
    bo.join().await;

    assert_eq!(bo.connect_to(&ana.room).await, Err(403));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_member_who_leaves_frees_their_place() {
    let cluster = Cluster::start_with(1, &[("ROOM_CAPACITY", "2")]).await;
    let ana = cluster.node(0).guest("Ana").await.join().await;
    let _bo = cluster.node(0).guest("Bo").await.join().await;
    let room = ana.room.clone();

    ana.leave().await;
    let cy = cluster.node(0).guest("Cy").await.join().await;

    assert_eq!(cy.room, room);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_guest_keeps_their_identity_across_joins() {
    let cluster = Cluster::start(1).await;
    let ana = cluster.node(0).guest("Ana").await;

    let mut first = ana.join().await;
    first.send("one").await;
    let first_id = first.expect("message").await["from"]["id"].clone();
    first.leave().await;

    let mut second = ana.join().await;
    second.send("two").await;
    let second_id = second.expect("message").await["from"]["id"].clone();

    assert!(first_id.is_string());
    assert_eq!(first_id, second_id);
}

#[tokio::test(flavor = "multi_thread")]
async fn joining_again_ends_the_guests_previous_connection() {
    let cluster = Cluster::start(1).await;
    let ana = cluster.node(0).guest("Ana").await;
    let mut first = ana.join().await;

    let mut second = ana.join().await;

    first.expect_closed().await;
    second.send("still here").await;
    second.expect_message("Ana", "still here").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_tab_takes_over_the_member() {
    let cluster = Cluster::start_with(1, &[("ROOM_CAPACITY", "1")]).await;
    let ana = cluster.node(0).guest("Ana").await;
    let mut first = ana.join().await;

    let mut second = ana.open(&first.room).await;
    first.expect_closed().await;

    second.send("hi").await;
    second.expect_message("Ana", "hi").await;
    let bo = cluster.node(0).guest("Bo").await.join().await;
    assert_ne!(
        bo.room, second.room,
        "the Room is still full, so Ana still holds her place"
    );
}
