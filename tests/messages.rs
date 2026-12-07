mod support;

use support::cluster::Cluster;

#[tokio::test(flavor = "multi_thread")]
async fn a_message_reaches_members_on_every_node() {
    let cluster = Cluster::start(3).await;
    let mut ana = cluster.node(0).guest("Ana").await.join().await;
    let mut bo = cluster.node(1).guest("Bo").await.join().await;
    let mut cy = cluster.node(2).guest("Cy").await.join().await;
    let mut dan = cluster.node(0).guest("Dan").await.join().await;

    bo.send("hello from B").await;

    ana.expect_message("Bo", "hello from B").await;
    bo.expect_message("Bo", "hello from B").await;
    cy.expect_message("Bo", "hello from B").await;
    dan.expect_message("Bo", "hello from B").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn messages_never_reach_members_of_other_rooms() {
    let cluster = Cluster::start_with(3, &[("ROOM_CAPACITY", "2")]).await;
    let mut ana = cluster.node(0).guest("Ana").await.join().await;
    let mut bo = cluster.node(1).guest("Bo").await.join().await;
    let mut cy = cluster.node(2).guest("Cy").await.join().await;
    let mut dan = cluster.node(0).guest("Dan").await.join().await;
    assert_eq!(bo.room, ana.room);
    assert_eq!(dan.room, cy.room);
    assert_ne!(cy.room, ana.room);

    ana.send("room one").await;
    cy.send("room two").await;

    bo.expect_message("Ana", "room one").await;
    dan.expect_message("Cy", "room two").await;
    ana.expect_message("Ana", "room one").await;
    cy.expect_message("Cy", "room two").await;
    for member in [&mut ana, &mut bo, &mut cy, &mut dan] {
        member.expect_no_message().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_hears_a_room_again_after_its_last_local_member_left() {
    let cluster = Cluster::start(3).await;
    let mut ana = cluster.node(0).guest("Ana").await.join().await;
    let bo = cluster.node(1).guest("Bo").await.join().await;

    bo.leave().await;
    let mut cy = cluster.node(1).guest("Cy").await.join().await;
    assert_eq!(cy.room, ana.room);

    ana.send("welcome back, B").await;

    cy.expect_message("Ana", "welcome back, B").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_member_leaving_one_node_doesnt_silence_the_room_for_others_there() {
    let cluster = Cluster::start(2).await;
    let mut ana = cluster.node(0).guest("Ana").await.join().await;
    let bo = cluster.node(1).guest("Bo").await.join().await;
    let mut cy = cluster.node(1).guest("Cy").await.join().await;

    bo.leave().await;
    ana.send("still here?").await;

    cy.expect_message("Ana", "still here?").await;
}
