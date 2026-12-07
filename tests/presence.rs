mod support;

use std::time::Duration;

use support::cluster::Cluster;

#[tokio::test(flavor = "multi_thread")]
async fn a_new_member_sees_who_is_present_and_the_others_see_them_join() {
    let cluster = Cluster::start(3).await;
    let mut ana = cluster.node(0).guest("Ana").await.join().await;
    let mut bo = cluster.node(1).guest("Bo").await.join().await;

    let mut cy = cluster.node(2).guest("Cy").await.join().await;

    assert_eq!(cy.expect_members().await, ["Ana", "Bo", "Cy"]);
    ana.expect_presence_of("joined", "Cy").await;
    bo.expect_presence_of("joined", "Cy").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_member_who_closes_their_socket_leaves_straight_away_on_every_node() {
    let cluster = Cluster::start_with(3, &[("ROOM_CAPACITY", "3")]).await;
    let mut ana = cluster.node(0).guest("Ana").await.join().await;
    let mut bo = cluster.node(1).guest("Bo").await.join().await;
    let cy = cluster.node(2).guest("Cy").await.join().await;

    cy.leave().await;

    ana.expect_presence_of("left", "Cy").await;
    bo.expect_presence_of("left", "Cy").await;
    let mut dan = cluster.node(2).guest("Dan").await.join().await;
    assert_eq!(dan.room, ana.room, "Cy's place was freed");
    assert_eq!(dan.expect_members().await, ["Ana", "Bo", "Dan"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn joining_again_leaves_the_room_for_everyone_else() {
    let cluster = Cluster::start(3).await;
    let mut ana = cluster.node(0).guest("Ana").await.join().await;
    let bo = cluster.node(1).guest("Bo").await;
    let _first = bo.join().await;
    ana.expect_presence_of("joined", "Bo").await;

    bo.via(cluster.node(2)).join().await;

    ana.expect_presence_of("left", "Bo").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_tab_is_not_a_new_member() {
    let cluster = Cluster::start(2).await;
    let mut ana = cluster.node(0).guest("Ana").await.join().await;
    let bo = cluster.node(1).guest("Bo").await;
    let first = bo.join().await;
    ana.expect_presence_of("joined", "Bo").await;

    let mut second = bo.via(cluster.node(0)).open(&first.room).await;

    assert_eq!(second.expect_members().await, ["Ana", "Bo"]);
    ana.expect_none("presence").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn heartbeats_keep_a_connected_member_present() {
    let cluster = Cluster::start_with(2, &[("ROOM_PRESENCE_TTL", "2"), ("ROOM_HEARTBEAT", "1")]).await;
    let _ana = cluster.node(0).guest("Ana").await.join().await;

    tokio::time::sleep(Duration::from_millis(3_500)).await;
    let mut bo = cluster.node(1).guest("Bo").await.join().await;

    assert_eq!(bo.expect_members().await, ["Ana", "Bo"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_closes_when_its_last_member_leaves_from_another_node() {
    let cluster = Cluster::start(3).await;
    let ana = cluster.node(0).guest("Ana").await;
    let first = ana.join().await;
    let bo = cluster.node(1).guest("Bo").await.join().await;
    let room = first.room.clone();

    first.leave().await;
    bo.leave().await;

    assert_eq!(ana.via(cluster.node(2)).connect_to(&room).await, Err(403));
    let cy = cluster.node(2).guest("Cy").await.join().await;
    assert_ne!(cy.room, room, "a closed Room never reopens");
}
